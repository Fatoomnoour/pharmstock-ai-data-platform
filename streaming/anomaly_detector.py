# streaming/anomaly_detector.py
# بيكشف anomalies في كل micro-batch من Spark

import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.alert_engine import send_alert

logger = logging.getLogger(__name__)

# Thresholds
LOW_STOCK_THRESHOLD  = 20   # وحدة
HIGH_SALES_THRESHOLD = 50   # مبيعات في micro-batch واحد
CRITICAL_EXPIRY_DAYS = 30


def detect_low_stock(sales_df: DataFrame):
    """
    يحسب إجمالي المبيعات في الـ batch ولو drug معين بيتباع كتير
    بيطلق low_stock alert.
    يُستدعى من spark_consumer في كل sales micro-batch.
    """
    if sales_df.isEmpty():
        return

    # اجمع الكميات المباعة لكل drug في الـ batch
    agg = (
        sales_df
        .groupBy("drug_id", "drug_name", "pharmacy_id")
        .agg(F.sum("quantity_sold").alias("total_sold"))
        .filter(F.col("total_sold") >= HIGH_SALES_THRESHOLD)
    )

    alerts = agg.collect()
    for row in alerts:
        msg = (
            f"[LOW STOCK RISK] {row.drug_name} (ID: {row.drug_id}) — "
            f"{row.total_sold} units sold in last batch @ pharmacy {row.pharmacy_id}"
        )
        logger.warning(msg)
        send_alert(
            level="warning",
            title=f"High Sales: {row.drug_name}",
            message=msg,
        )


def detect_expiry_anomaly(expiry_df: DataFrame):
    """
    يفلتر الـ expiry events اللي alert_level = critical
    ويبعت Slack alert فوري.
    يُستدعى من spark_consumer في كل expiry micro-batch.
    """
    if expiry_df.isEmpty():
        return

    critical = (
        expiry_df
        .filter(
            (F.col("alert_level") == "critical") &
            (F.col("days_to_expiry") <= CRITICAL_EXPIRY_DAYS)
        )
    )

    for row in critical.collect():
        msg = (
            f"[EXPIRY CRITICAL] {row.drug_name} — "
            f"expires in {row.days_to_expiry} days, "
            f"{row.quantity_at_risk} units at risk @ {row.pharmacy_id}"
        )
        logger.error(msg)
        send_alert(
            level="critical",
            title=f"Expiry Alert: {row.drug_name}",
            message=msg,
        )


def detect_sales_spike(sales_df: DataFrame, window_minutes: int = 5):
    """
    يكشف spikes في المبيعات باستخدام Spark window functions.
    لو drug معين اتباع أكتر من المعتاد في الـ time window ده.
    """
    if sales_df.isEmpty():
        return

    windowed = (
        sales_df
        .groupBy(
            F.window("event_ts", f"{window_minutes} minutes"),
            "drug_id", "drug_name"
        )
        .agg(
            F.sum("quantity_sold").alias("window_sales"),
            F.count("*").alias("transaction_count"),
            F.avg("unit_price").alias("avg_price"),
        )
        .filter(F.col("window_sales") > HIGH_SALES_THRESHOLD)
    )

    for row in windowed.collect():
        logger.warning(
            f"[SALES SPIKE] {row.drug_name}: {row.window_sales} units "
            f"in {window_minutes}min window ({row.transaction_count} transactions)"
        )