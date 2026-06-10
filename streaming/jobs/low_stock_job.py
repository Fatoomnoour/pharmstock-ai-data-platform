# streaming/jobs/low_stock_job.py
# يحسب الـ running stock level ويرفع alert لو وصل الـ threshold

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.alert_engine import send_alert
from streaming.bigquery_writer import BigQueryWriter

HIGH_SALES_VELOCITY_THRESHOLD = 50

def run_low_stock_job(batch_df: DataFrame, batch_id: int):
    """
    يراقب سرعة المبيعات في كل micro-batch.
    لو drug اتباع بكثافة غير طبيعية → alert + BQ write.
    (الـ running stock level الحقيقي بيتحسب في dbt int_stock_level)
    """
    agg = (
        batch_df
        .groupBy("drug_id", "drug_name", "pharmacy_id")
        .agg(
            F.sum("quantity_sold").alias("total_sold"),
            F.count("*").alias("num_transactions"),
            F.sum(F.col("quantity_sold") * F.col("unit_price")).alias("revenue"),
        )
        .withColumn("batch_id", F.lit(batch_id))
        .withColumn("processed_at", F.current_timestamp())
    )

    high_velocity = agg.filter(F.col("total_sold") >= HIGH_SALES_VELOCITY_THRESHOLD)
    for row in high_velocity.collect():
        send_alert(
            level="warning",
            title=f"High Sales Velocity: {row.drug_name}",
            message=f"{row.total_sold} units sold in batch — monitor stock level",
            extra={"pharmacy": row.pharmacy_id, "revenue": row.revenue},
        )

    BigQueryWriter().write(agg, "stock_movement_summary")
