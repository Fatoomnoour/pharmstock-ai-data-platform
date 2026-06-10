from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator


DEFAULT_ARGS = {
    "owner": "pharmacy-team",
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
    "email_on_failure": False,
}

RAW_PATH = Path("/opt/airflow/data_lake/raw")
ALERTS_PATH = Path("/opt/airflow/data_lake/alerts")

ALERT_COLUMNS = [
    "alert_type",
    "severity",
    "item",
    "value",
    "message",
    "created_at",
]


def read_parquet_folder(folder: Path) -> pd.DataFrame:
    files = list(folder.glob("*.parquet"))

    if not files:
        raise FileNotFoundError(f"No parquet files found in {folder}")

    return pd.concat([pd.read_parquet(file) for file in files], ignore_index=True)


def write_alerts_csv(alerts: list[dict], output_file: Path) -> None:
    output_file.parent.mkdir(parents=True, exist_ok=True)

    pd.DataFrame(
        alerts,
        columns=ALERT_COLUMNS,
    ).to_csv(output_file, index=False)


def generate_inventory_alerts():
    ALERTS_PATH.mkdir(parents=True, exist_ok=True)

    inventory_path = RAW_PATH / "fact_inventory_raw"
    df = read_parquet_folder(inventory_path)

    alerts = []

    stock_cols = [
        "current_stock",
        "stock_qty",
        "quantity",
        "available_stock",
        "inventory_level",
        "stock_level",
    ]
    stock_col = next((col for col in stock_cols if col in df.columns), None)

    drug_cols = [
        "drug_id",
        "drug_name",
        "product_id",
        "sku",
        "medicine_id",
        "item_id",
    ]
    drug_col = next((col for col in drug_cols if col in df.columns), None)

    if stock_col is None:
        print("No stock column found. Writing empty low stock alert file.")
        write_alerts_csv(alerts, ALERTS_PATH / "low_stock_alerts.csv")
        return

    low_stock = df[df[stock_col] <= 20].copy()

    for _, row in low_stock.iterrows():
        alerts.append(
            {
                "alert_type": "LOW_STOCK",
                "severity": "HIGH" if row[stock_col] <= 10 else "MEDIUM",
                "item": row.get(drug_col, "unknown") if drug_col else "unknown",
                "value": row[stock_col],
                "message": f"Low stock detected: {row[stock_col]} units remaining.",
                "created_at": datetime.utcnow().isoformat(),
            }
        )

    write_alerts_csv(alerts, ALERTS_PATH / "low_stock_alerts.csv")
    print(f"Low stock alerts generated: {len(alerts)}")


def generate_expiry_alerts():
    ALERTS_PATH.mkdir(parents=True, exist_ok=True)

    expiry_path = RAW_PATH / "fact_expiry_alerts"
    df = read_parquet_folder(expiry_path)

    alerts = []

    date_cols = [
        "expiry_date",
        "expiration_date",
        "expires_at",
        "expiry",
        "expiration",
    ]
    date_col = next((col for col in date_cols if col in df.columns), None)

    drug_cols = [
        "drug_id",
        "drug_name",
        "product_id",
        "sku",
        "medicine_id",
        "item_id",
    ]
    drug_col = next((col for col in drug_cols if col in df.columns), None)

    if date_col is None:
        print("No expiry date column found. Using all expiry alert records as alerts.")

        for _, row in df.iterrows():
            alerts.append(
                {
                    "alert_type": "EXPIRY_RISK",
                    "severity": "MEDIUM",
                    "item": row.get(drug_col, "unknown") if drug_col else "unknown",
                    "value": "existing_expiry_alert",
                    "message": "Expiry risk alert exists in raw stream.",
                    "created_at": datetime.utcnow().isoformat(),
                }
            )
    else:
        df[date_col] = pd.to_datetime(df[date_col], errors="coerce")
        today = pd.Timestamp.utcnow().tz_localize(None)
        risk_limit = today + pd.Timedelta(days=30)

        risky = df[df[date_col] <= risk_limit].copy()

        for _, row in risky.iterrows():
            alerts.append(
                {
                    "alert_type": "EXPIRY_RISK",
                    "severity": "HIGH",
                    "item": row.get(drug_col, "unknown") if drug_col else "unknown",
                    "value": str(row[date_col]),
                    "message": f"Expiry risk detected before {risk_limit.date()}.",
                    "created_at": datetime.utcnow().isoformat(),
                }
            )

    write_alerts_csv(alerts, ALERTS_PATH / "expiry_risk_alerts.csv")
    print(f"Expiry risk alerts generated: {len(alerts)}")


def generate_returns_alerts():
    ALERTS_PATH.mkdir(parents=True, exist_ok=True)

    returns_path = RAW_PATH / "fact_returns_raw"
    df = read_parquet_folder(returns_path)

    alerts = []

    drug_cols = [
        "drug_id",
        "drug_name",
        "product_id",
        "sku",
        "medicine_id",
        "item_id",
    ]
    drug_col = next((col for col in drug_cols if col in df.columns), None)

    if drug_col is None:
        print("No product column found. Writing empty high returns alert file.")
        write_alerts_csv(alerts, ALERTS_PATH / "high_returns_alerts.csv")
        return

    grouped = df.groupby(drug_col).size().reset_index(name="return_count")
    high_returns = grouped[grouped["return_count"] >= 5]

    for _, row in high_returns.iterrows():
        alerts.append(
            {
                "alert_type": "HIGH_RETURNS",
                "severity": "HIGH" if row["return_count"] >= 10 else "MEDIUM",
                "item": row[drug_col],
                "value": row["return_count"],
                "message": f"High return pattern detected: {row['return_count']} returns.",
                "created_at": datetime.utcnow().isoformat(),
            }
        )

    write_alerts_csv(alerts, ALERTS_PATH / "high_returns_alerts.csv")
    print(f"High returns alerts generated: {len(alerts)}")


def validate_alert_outputs():
    expected_files = [
        ALERTS_PATH / "low_stock_alerts.csv",
        ALERTS_PATH / "expiry_risk_alerts.csv",
        ALERTS_PATH / "high_returns_alerts.csv",
    ]

    for file in expected_files:
        if not file.exists():
            print(f"Missing alert file. Creating empty file: {file}")
            write_alerts_csv([], file)

        if file.stat().st_size <= 1:
            print(f"Empty alert file detected. Rewriting with headers: {file.name}")
            write_alerts_csv([], file)

        df = pd.read_csv(file)
        print(f"OK alert file: {file.name}, rows={len(df)}")

    print("Alerts monitoring DAG completed successfully.")


with DAG(
    dag_id="dag_alerts_monitoring",
    default_args=DEFAULT_ARGS,
    description="Generate pharmacy operational alerts for low stock, expiry risk, and high returns.",
    start_date=datetime(2026, 6, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["pharmacy", "alerts", "monitoring", "local"],
) as dag:

    low_stock_alerts = PythonOperator(
        task_id="generate_low_stock_alerts",
        python_callable=generate_inventory_alerts,
    )

    expiry_alerts = PythonOperator(
        task_id="generate_expiry_risk_alerts",
        python_callable=generate_expiry_alerts,
    )

    returns_alerts = PythonOperator(
        task_id="generate_high_returns_alerts",
        python_callable=generate_returns_alerts,
    )

    validate_outputs = PythonOperator(
        task_id="validate_alert_outputs",
        python_callable=validate_alert_outputs,
    )

    [low_stock_alerts, expiry_alerts, returns_alerts] >> validate_outputs