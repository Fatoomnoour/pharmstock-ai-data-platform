# streaming/spark_consumer.py

import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from streaming.anomaly_detector import detect_expiry_anomaly, detect_low_stock
from streaming.bigquery_writer import BigQueryWriter
from streaming.config.spark_config import (
    CHECKPOINTS,
    KAFKA_BOOTSTRAP,
    build_spark_session,
)

logger = logging.getLogger(__name__)

# ── Schemas ───────────────────────────────────────
SALE_SCHEMA = StructType([
    StructField("event_id",      StringType()),
    StructField("event_type",    StringType()),
    StructField("pharmacy_id",   StringType()),
    StructField("timestamp",     StringType()),
    StructField("drug_id",       StringType()),
    StructField("drug_name",     StringType()),
    StructField("quantity_sold", IntegerType()),
    StructField("unit_price",    DoubleType()),
    StructField("prescription",  BooleanType()),
])

INVENTORY_SCHEMA = StructType([
    StructField("event_id",       StringType()),
    StructField("event_type",     StringType()),
    StructField("pharmacy_id",    StringType()),
    StructField("timestamp",      StringType()),
    StructField("drug_id",        StringType()),
    StructField("drug_name",      StringType()),
    StructField("quantity_added", IntegerType()),
    StructField("supplier_id",    StringType()),
    StructField("batch_number",   StringType()),
    StructField("expiry_date",    StringType()),
    StructField("cost_per_unit",  DoubleType()),
])

EXPIRY_SCHEMA = StructType([
    StructField("event_id",         StringType()),
    StructField("event_type",       StringType()),
    StructField("pharmacy_id",      StringType()),
    StructField("timestamp",        StringType()),
    StructField("drug_id",          StringType()),
    StructField("drug_name",        StringType()),
    StructField("days_to_expiry",   IntegerType()),
    StructField("quantity_at_risk", IntegerType()),
    StructField("alert_level",      StringType()),
])

RETURN_SCHEMA = StructType([
    StructField("event_id",          StringType()),
    StructField("event_type",        StringType()),
    StructField("pharmacy_id",       StringType()),
    StructField("timestamp",         StringType()),
    StructField("drug_id",           StringType()),
    StructField("drug_name",         StringType()),
    StructField("quantity_returned", IntegerType()),
    StructField("reason",            StringType()),
    StructField("refund_amount",     DoubleType()),
])


def read_kafka_stream(spark, topic: str) -> DataFrame:
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )


def parse_stream(raw_df: DataFrame, schema: StructType) -> DataFrame:
    return (
        raw_df
        .select(F.from_json(
            F.col("value").cast("string"), schema
        ).alias("data"))
        .select("data.*")
        .withColumn("event_ts",     F.to_timestamp("timestamp"))
        .withColumn("ingestion_ts", F.current_timestamp())
    )


def run_all_streams():
    spark = build_spark_session()
    bq    = BigQueryWriter()

    # ── Sales ─────────────────────────────────────
    def process_sales(df, eid):
        bq.write(df, "fact_sales_raw")
        detect_low_stock(df)

    sales_df = parse_stream(
        read_kafka_stream(spark, "stock.sale.transaction"), SALE_SCHEMA
    )
    (
        sales_df.writeStream
        .foreachBatch(process_sales)
        .option("checkpointLocation", CHECKPOINTS["sales"])
        .trigger(processingTime="10 seconds")
        .start()
    )

    # ── Inventory ──────────────────────────────────
    inv_df = parse_stream(
        read_kafka_stream(spark, "stock.inventory.updated"), INVENTORY_SCHEMA
    )
    (
        inv_df.writeStream
        .foreachBatch(lambda df, eid: bq.write(df, "fact_inventory_raw"))
        .option("checkpointLocation", CHECKPOINTS["inventory"])
        .trigger(processingTime="10 seconds")
        .start()
    )

    # ── Expiry ─────────────────────────────────────
    def process_expiry(df, eid):
        bq.write(df, "fact_expiry_alerts")
        detect_expiry_anomaly(df)

    exp_df = parse_stream(
        read_kafka_stream(spark, "stock.expiry.alert"), EXPIRY_SCHEMA
    )
    (
        exp_df.writeStream
        .foreachBatch(process_expiry)
        .option("checkpointLocation", CHECKPOINTS["expiry"])
        .trigger(processingTime="30 seconds")
        .start()
    )

    # ── Returns ────────────────────────────────────
    ret_df = parse_stream(
        read_kafka_stream(spark, "stock.return.processed"), RETURN_SCHEMA
    )
    (
        ret_df.writeStream
        .foreachBatch(lambda df, eid: bq.write(df, "fact_returns_raw"))
        .option("checkpointLocation", CHECKPOINTS["returns"])
        .trigger(processingTime="10 seconds")
        .start()
    )

    logger.info("All 4 streaming queries started. Awaiting termination...")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    run_all_streams()