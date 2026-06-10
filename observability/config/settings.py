import os

from dotenv import load_dotenv

load_dotenv()

SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_URL", "")

FRESHNESS_WARN_HOURS = int(os.getenv("FRESHNESS_WARN_HOURS", "1"))
FRESHNESS_ERROR_HOURS = int(os.getenv("FRESHNESS_ERROR_HOURS", "6"))

LOW_STOCK_THRESHOLD = int(os.getenv("LOW_STOCK_THRESHOLD", "20"))
CRITICAL_EXPIRY_DAYS = int(os.getenv("CRITICAL_EXPIRY_DAYS", "30"))

DAG_SUCCESS_THRESHOLD = float(os.getenv("DAG_SUCCESS_THRESHOLD", "0.95"))
KAFKA_LAG_WARN_MESSAGES = int(os.getenv("KAFKA_LAG_WARN_MESSAGES", "1000"))
KAFKA_LAG_ERROR_MESSAGES = int(os.getenv("KAFKA_LAG_ERROR_MESSAGES", "5000"))

GCP_PROJECT = os.getenv("GCP_PROJECT_ID", "your-project")
BQ_DATASET_RAW = os.getenv("BQ_DATASET_RAW", "pharmacy_raw")
BQ_DATASET_STAGING = os.getenv("BQ_DATASET_STAGING", "pharmacy_staging")
BQ_DATASET_MARTS = os.getenv("BQ_DATASET_MARTS", "pharmacy_marts")

OBSERVABILITY_TABLE = "observability_checks"
