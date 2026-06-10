from datetime import timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago


DEFAULT_ARGS = {
    "owner": "pharmacy-team",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


RAW_BASE_PATH = "/opt/airflow/data_lake/raw"


def check_parquet_table(table_name: str, required_columns: list[str], min_rows: int = 1):
    from pathlib import Path

    import pandas as pd

    table_path = Path(RAW_BASE_PATH) / table_name

    assert table_path.exists(), f"Missing table path: {table_path}"

    files = list(table_path.glob("*.parquet"))

    assert files, f"No parquet files found in: {table_path}"

    df = pd.read_parquet(table_path)

    assert len(df) >= min_rows, f"{table_name} has {len(df)} rows, expected >= {min_rows}"

    missing_cols = [col for col in required_columns if col not in df.columns]

    assert not missing_cols, f"{table_name} missing columns: {missing_cols}"

    null_count = df[required_columns].isnull().sum().sum()

    assert null_count == 0, f"{table_name} has nulls in required columns: {null_count}"

    print(f"OK: {table_name} — rows={len(df)}, files={len(files)}")


def check_sales_raw(**context):
    check_parquet_table(
        table_name="fact_sales_raw",
        required_columns=[
            "event_id",
            "event_type",
            "pharmacy_id",
            "drug_id",
            "drug_name",
            "quantity_sold",
            "unit_price",
            "event_ts",
            "ingestion_ts",
        ],
    )


def check_inventory_raw(**context):
    check_parquet_table(
        table_name="fact_inventory_raw",
        required_columns=[
            "event_id",
            "event_type",
            "pharmacy_id",
            "drug_id",
            "drug_name",
            "quantity_added",
            "supplier_id",
            "batch_number",
            "expiry_date",
            "cost_per_unit",
            "event_ts",
            "ingestion_ts",
        ],
    )


def check_expiry_alerts(**context):
    check_parquet_table(
        table_name="fact_expiry_alerts",
        required_columns=[
            "event_id",
            "event_type",
            "pharmacy_id",
            "drug_id",
            "drug_name",
            "days_to_expiry",
            "quantity_at_risk",
            "alert_level",
            "event_ts",
            "ingestion_ts",
        ],
    )


def check_returns_raw(**context):
    check_parquet_table(
        table_name="fact_returns_raw",
        required_columns=[
            "event_id",
            "event_type",
            "pharmacy_id",
            "drug_id",
            "drug_name",
            "quantity_returned",
            "reason",
            "refund_amount",
            "event_ts",
            "ingestion_ts",
        ],
    )


def check_data_quality_rules(**context):
    from pathlib import Path

    import pandas as pd

    sales_path = Path(RAW_BASE_PATH) / "fact_sales_raw"
    inventory_path = Path(RAW_BASE_PATH) / "fact_inventory_raw"
    expiry_path = Path(RAW_BASE_PATH) / "fact_expiry_alerts"
    returns_path = Path(RAW_BASE_PATH) / "fact_returns_raw"

    sales = pd.read_parquet(sales_path)
    inventory = pd.read_parquet(inventory_path)
    expiry = pd.read_parquet(expiry_path)
    returns = pd.read_parquet(returns_path)

    assert (sales["quantity_sold"] >= 0).all(), "Negative quantity_sold found"
    assert (sales["unit_price"] >= 0).all(), "Negative unit_price found"

    assert (inventory["quantity_added"] >= 0).all(), "Negative quantity_added found"
    assert (inventory["cost_per_unit"] >= 0).all(), "Negative cost_per_unit found"

    assert (expiry["days_to_expiry"] >= 0).all(), "Negative days_to_expiry found"
    assert (expiry["quantity_at_risk"] >= 0).all(), "Negative quantity_at_risk found"

    assert (returns["quantity_returned"] >= 0).all(), "Negative quantity_returned found"
    assert (returns["refund_amount"] >= 0).all(), "Negative refund_amount found"

    print("Business data quality rules passed.")


def check_ml_artifacts(**context):
    import os

    files = [
        "/opt/airflow/ml/mock_data/demand_signals.csv",
        "/opt/airflow/ml/mock_data/forecasts.csv",
        "/opt/airflow/ml/demand_forecasting/config.yaml",
    ]

    for file_path in files:
        assert os.path.exists(file_path), f"Missing: {file_path}"
        print("OK:", file_path)


def check_rag_data(**context):
    import os

    paths = [
        "/opt/airflow/rag/data/drug_info.json",
        "/opt/airflow/rag/data/symptoms.json",
    ]

    for path in paths:
        assert os.path.exists(path), f"Missing: {path}"
        print("OK:", path)


with DAG(
    dag_id="dag_data_quality",
    default_args=DEFAULT_ARGS,
    description="Local data lake quality checks",
    schedule_interval="0 1 * * *",
    start_date=days_ago(1),
    catchup=False,
    tags=["quality", "local"],
) as dag:

    t_sales = PythonOperator(
        task_id="check_sales_raw",
        python_callable=check_sales_raw,
    )

    t_inventory = PythonOperator(
        task_id="check_inventory_raw",
        python_callable=check_inventory_raw,
    )

    t_expiry = PythonOperator(
        task_id="check_expiry_alerts",
        python_callable=check_expiry_alerts,
    )

    t_returns = PythonOperator(
        task_id="check_returns_raw",
        python_callable=check_returns_raw,
    )

    t_rules = PythonOperator(
        task_id="check_data_quality_rules",
        python_callable=check_data_quality_rules,
    )

    t_ml = PythonOperator(
        task_id="check_ml_artifacts",
        python_callable=check_ml_artifacts,
    )

    t_rag = PythonOperator(
        task_id="check_rag_data",
        python_callable=check_rag_data,
    )

    [t_sales, t_inventory, t_expiry, t_returns] >> t_rules >> [t_ml, t_rag]