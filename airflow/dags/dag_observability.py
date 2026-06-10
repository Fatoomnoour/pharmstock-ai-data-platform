from datetime import timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago


DEFAULT_ARGS = {
    "owner": "pharmacy-team",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


PROJECT_ROOT = Path("/opt/airflow")
RAW_PATH = PROJECT_ROOT / "data_lake/raw"
MARTS_PATH = PROJECT_ROOT / "data_lake/marts"


def check_raw_data_lake(**context):
    required_tables = [
        "fact_sales_raw",
        "fact_inventory_raw",
        "fact_expiry_alerts",
        "fact_returns_raw",
    ]

    total_files = 0

    for table in required_tables:
        table_path = RAW_PATH / table

        assert table_path.exists(), f"Missing raw table path: {table_path}"

        files = list(table_path.glob("*.parquet"))

        assert files, f"No parquet files found for raw table: {table}"

        total_files += len(files)

        print(f"OK raw table: {table}, parquet_files={len(files)}")

    context["ti"].xcom_push(key="raw_parquet_files", value=total_files)

    print(f"Raw data lake OK. Total parquet files: {total_files}")


def check_marts(**context):
    required_marts = [
        "mart_daily_sales",
        "mart_inventory_kpis",
        "mart_returns",
    ]

    for mart in required_marts:
        mart_file = MARTS_PATH / mart / "data.parquet"

        assert mart_file.exists(), f"Missing mart file: {mart_file}"

        print(f"OK mart: {mart_file}")

    print("Marts OK.")


def check_ml_artifacts(**context):
    required_files = [
        PROJECT_ROOT / "ml/mock_data/demand_signals.csv",
        PROJECT_ROOT / "ml/mock_data/forecasts.csv",
        PROJECT_ROOT / "ml/demand_forecasting/config.yaml",
    ]

    for file_path in required_files:
        assert file_path.exists(), f"Missing ML artifact: {file_path}"
        print(f"OK ML artifact: {file_path}")

    print("ML artifacts OK.")


def check_rag_artifacts(**context):
    required_files = [
        PROJECT_ROOT / "rag/data/drug_info.json",
        PROJECT_ROOT / "rag/data/symptoms.json",
    ]

    for file_path in required_files:
        assert file_path.exists(), f"Missing RAG file: {file_path}"
        print(f"OK RAG file: {file_path}")

    print("RAG artifacts OK.")


def generate_observability_report(**context):
    raw_files = context["ti"].xcom_pull(
        task_ids="check_raw_data_lake",
        key="raw_parquet_files",
    )

    report = {
        "status": "ok",
        "raw_parquet_files": raw_files,
        "warehouse_mode": "local",
        "dashboard": "http://localhost:8501",
        "airflow": "http://localhost:8080",
        "mlflow": "http://localhost:5000",
    }

    print("Observability Report:")
    for key, value in report.items():
        print(f"{key}: {value}")


with DAG(
    dag_id="dag_observability",
    default_args=DEFAULT_ARGS,
    description="Hourly local observability checks",
    schedule_interval="0 * * * *",
    start_date=days_ago(1),
    catchup=False,
    tags=["observability", "local"],
) as dag:

    t_raw = PythonOperator(
        task_id="check_raw_data_lake",
        python_callable=check_raw_data_lake,
    )

    t_marts = PythonOperator(
        task_id="check_marts",
        python_callable=check_marts,
    )

    t_ml = PythonOperator(
        task_id="check_ml_artifacts",
        python_callable=check_ml_artifacts,
    )

    t_rag = PythonOperator(
        task_id="check_rag_artifacts",
        python_callable=check_rag_artifacts,
    )

    t_report = PythonOperator(
        task_id="generate_observability_report",
        python_callable=generate_observability_report,
    )

    [t_raw, t_marts, t_ml, t_rag] >> t_report