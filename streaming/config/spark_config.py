# streaming/config/spark_config.py
import os

from dotenv import load_dotenv
from pyspark.sql import SparkSession

load_dotenv()

# ── Kafka ──────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPICS = ",".join([
    "stock.sale.transaction",
    "stock.inventory.updated",
    "stock.expiry.alert",
    "stock.return.processed",
])

# ── BigQuery ───────────────────────────────────────
GCP_PROJECT    = os.getenv("GCP_PROJECT_ID", "your-project")
BQ_DATASET_RAW = os.getenv("BQ_DATASET_RAW", "pharmacy_raw")
BQ_TEMP_BUCKET = os.getenv("BQ_TEMP_BUCKET", "your-temp-bucket")

# ── Spark Checkpoints ─────────────────────────────
# production → GCS path (gs://your-bucket/checkpoints)
# development → local path (./checkpoints)
CHECKPOINT_BASE = os.getenv("SPARK_CHECKPOINT_DIR", "./checkpoints")
CHECKPOINTS = {
    "sales":     f"{CHECKPOINT_BASE}/sales",
    "inventory": f"{CHECKPOINT_BASE}/inventory",
    "expiry":    f"{CHECKPOINT_BASE}/expiry",
    "returns":   f"{CHECKPOINT_BASE}/returns",
}

# ── Spark Session Builder ─────────────────────────
def build_spark_session(app_name: str = "PharmacyStreaming") -> SparkSession:
    """
    يبني SparkSession مع:
    - BigQuery connector  (spark-bigquery-with-dependencies)
    - Kafka connector     (spark-sql-kafka)
    - GCS filesystem      (عبر hadoop configs — الـ jar بيتحمل في Dockerfile.spark)

    ملاحظة: GCS connector مش ضمن spark.jars.packages —
    لازم يكون كـ jar ثابت داخل /opt/spark/jars في الـ Docker image.
    """
    gcs_creds = os.getenv("GOOGLE_APPLICATION_CREDENTIALS", "")

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))

        # ── Connectors ──────────────────────────────
        .config(
            "spark.jars.packages",
            "com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.36.1,"
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
        )

        # ── GCS Filesystem (إلزامي للـ BQ_TEMP_BUCKET) ──
        .config(
            "spark.hadoop.fs.gs.impl",
            "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem",
        )
        .config(
            "spark.hadoop.fs.AbstractFileSystem.gs.impl",
            "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS",
        )

        # ── GCP Auth ────────────────────────────────
        .config(
            "spark.hadoop.google.cloud.auth.service.account.enable",
            "true",
        )
        .config(
            "spark.hadoop.google.cloud.auth.service.account.json.keyfile",
            gcs_creds,
        )

        # ── Performance ─────────────────────────────
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    return spark