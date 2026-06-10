from datetime import timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago


DEFAULT_ARGS = {
    "owner": "pharmacy-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


RAW_BASE_PATH = Path("/opt/airflow/data_lake/raw")
MARTS_BASE_PATH = Path("/opt/airflow/data_lake/marts")


def read_raw_table(table_name: str):
    import pandas as pd

    table_path = RAW_BASE_PATH / table_name

    assert table_path.exists(), f"Missing raw table: {table_path}"

    files = list(table_path.glob("*.parquet"))

    assert files, f"No parquet files found for: {table_name}"

    return pd.read_parquet(table_path)


def write_mart(df, mart_name: str):
    output_path = MARTS_BASE_PATH / mart_name

    output_path.mkdir(parents=True, exist_ok=True)

    df.to_parquet(output_path / "data.parquet", index=False)

    print(f"Written mart: {output_path} rows={len(df)}")


def build_daily_sales_mart(**context):
    import pandas as pd

    sales = read_raw_table("fact_sales_raw")

    sales["event_ts"] = pd.to_datetime(sales["event_ts"], errors="coerce")
    sales["quantity_sold"] = pd.to_numeric(
        sales["quantity_sold"], errors="coerce"
    ).fillna(0)
    sales["unit_price"] = pd.to_numeric(
        sales["unit_price"], errors="coerce"
    ).fillna(0)

    sales["sale_date"] = sales["event_ts"].dt.date
    sales["sales_amount"] = sales["quantity_sold"] * sales["unit_price"]

    daily_sales = (
        sales.dropna(subset=["sale_date"])
        .groupby(["sale_date", "pharmacy_id", "drug_id", "drug_name"], as_index=False)
        .agg(
            units_sold=("quantity_sold", "sum"),
            sales_revenue=("sales_amount", "sum"),
            sales_events=("event_id", "count"),
            avg_unit_price=("unit_price", "mean"),
        )
    )

    write_mart(daily_sales, "mart_daily_sales")


def build_inventory_kpis_mart(**context):
    import pandas as pd

    inventory = read_raw_table("fact_inventory_raw")
    sales = read_raw_table("fact_sales_raw")
    expiry = read_raw_table("fact_expiry_alerts")

    inventory["quantity_added"] = pd.to_numeric(
        inventory["quantity_added"], errors="coerce"
    ).fillna(0)

    sales["quantity_sold"] = pd.to_numeric(
        sales["quantity_sold"], errors="coerce"
    ).fillna(0)

    stock = (
        inventory.groupby(["pharmacy_id", "drug_id", "drug_name"], as_index=False)
        .agg(
            total_restocked=("quantity_added", "sum"),
            restock_events=("event_id", "count"),
            avg_cost_per_unit=("cost_per_unit", "mean"),
        )
    )

    sold = (
        sales.groupby(["pharmacy_id", "drug_id"], as_index=False)
        .agg(
            total_sold=("quantity_sold", "sum"),
            sales_events=("event_id", "count"),
        )
    )

    stock = stock.merge(sold, on=["pharmacy_id", "drug_id"], how="left")

    stock["total_sold"] = stock["total_sold"].fillna(0)
    stock["sales_events"] = stock["sales_events"].fillna(0)

    stock["current_stock_estimate"] = (
        stock["total_restocked"] - stock["total_sold"]
    ).clip(lower=0)

    if not expiry.empty:
        expiry["quantity_at_risk"] = pd.to_numeric(
            expiry["quantity_at_risk"], errors="coerce"
        ).fillna(0)

        expiry_summary = (
            expiry.groupby(["pharmacy_id", "drug_id"], as_index=False)
            .agg(
                expiry_alerts=("event_id", "count"),
                quantity_at_risk=("quantity_at_risk", "sum"),
                min_days_to_expiry=("days_to_expiry", "min"),
            )
        )

        stock = stock.merge(expiry_summary, on=["pharmacy_id", "drug_id"], how="left")
    else:
        stock["expiry_alerts"] = 0
        stock["quantity_at_risk"] = 0
        stock["min_days_to_expiry"] = None

    for col in ["expiry_alerts", "quantity_at_risk"]:
        stock[col] = stock[col].fillna(0)

    def stock_status(row):
        current = row["current_stock_estimate"]
        at_risk = row["quantity_at_risk"]

        if current <= 0:
            return "out_of_stock"
        if current < 50:
            return "low_stock"
        if at_risk > 500:
            return "expiry_risk"
        if current < 200:
            return "medium_stock"
        return "ok"

    stock["stock_status"] = stock.apply(stock_status, axis=1)

    stock["reorder_urgency_score"] = (
        stock["total_sold"] * 0.6
        + (stock["current_stock_estimate"] < 50).astype(int) * 50
        + stock["expiry_alerts"] * 5
    ).round(1)

    write_mart(stock, "mart_inventory_kpis")


def build_returns_mart(**context):
    import pandas as pd

    returns = read_raw_table("fact_returns_raw")

    returns["refund_amount"] = pd.to_numeric(
        returns["refund_amount"], errors="coerce"
    ).fillna(0)

    returns["quantity_returned"] = pd.to_numeric(
        returns["quantity_returned"], errors="coerce"
    ).fillna(0)

    returns_mart = (
        returns.groupby(["pharmacy_id", "drug_id", "drug_name", "reason"], as_index=False)
        .agg(
            return_events=("event_id", "count"),
            total_quantity_returned=("quantity_returned", "sum"),
            total_refund_amount=("refund_amount", "sum"),
        )
    )

    write_mart(returns_mart, "mart_returns")


def validate_marts(**context):
    import pandas as pd

    required_marts = [
        "mart_daily_sales",
        "mart_inventory_kpis",
        "mart_returns",
    ]

    for mart in required_marts:
        path = MARTS_BASE_PATH / mart / "data.parquet"

        assert path.exists(), f"Missing mart output: {path}"

        df = pd.read_parquet(path)

        assert len(df) > 0, f"Empty mart: {mart}"

        print(f"Validated mart: {mart} rows={len(df)}")


with DAG(
    dag_id="dag_dbt_daily",
    default_args=DEFAULT_ARGS,
    description="Local daily marts build from Parquet raw data",
    schedule_interval="0 2 * * *",
    start_date=days_ago(1),
    catchup=False,
    tags=["warehouse", "local", "marts"],
) as dag:

    daily_sales = PythonOperator(
        task_id="build_daily_sales_mart",
        python_callable=build_daily_sales_mart,
    )

    inventory_kpis = PythonOperator(
        task_id="build_inventory_kpis_mart",
        python_callable=build_inventory_kpis_mart,
    )

    returns_mart = PythonOperator(
        task_id="build_returns_mart",
        python_callable=build_returns_mart,
    )

    validate = PythonOperator(
        task_id="validate_marts",
        python_callable=validate_marts,
    )

    [daily_sales, inventory_kpis, returns_mart] >> validate