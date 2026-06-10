# streaming/jobs/sales_aggregator.py

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from streaming.bigquery_writer import BigQueryWriter


def run_sales_aggregator(batch_df: DataFrame, batch_id: int):
    """
    يعمل hourly aggregation على المبيعات.
    النتيجة بتيجي Layer 3 (dbt) وتتحول لـ mart_sales_summary.
    """
    hourly = (
        batch_df
        .withColumn("hour", F.date_trunc("hour", "event_ts"))
        .groupBy("hour", "pharmacy_id", "drug_id", "drug_name")
        .agg(
            F.sum("quantity_sold").alias("hourly_qty"),
            F.sum(
                F.col("quantity_sold") * F.col("unit_price")
            ).alias("hourly_revenue"),
            F.countDistinct("event_id").alias("num_transactions"),
            F.avg("unit_price").alias("avg_price"),
        )
        .withColumn("batch_id", F.lit(batch_id))
    )
    BigQueryWriter().write(hourly, "sales_hourly_agg")