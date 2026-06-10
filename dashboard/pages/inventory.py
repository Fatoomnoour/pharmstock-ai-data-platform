import os
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st


LOCAL_WAREHOUSE_PATH = os.getenv("LOCAL_WAREHOUSE_PATH", "/app/data_lake/raw")


@st.cache_data(ttl=30)
def read_lake_table(table_name: str) -> pd.DataFrame:
    table_path = Path(LOCAL_WAREHOUSE_PATH) / table_name

    if not table_path.exists():
        return pd.DataFrame()

    files = list(table_path.glob("*.parquet"))
    if not files:
        return pd.DataFrame()

    try:
        return pd.read_parquet(table_path)
    except Exception as exc:
        st.warning(f"Could not read {table_name}: {exc}")
        return pd.DataFrame()


@st.cache_data(ttl=60)
def load_mock_data() -> pd.DataFrame:
    path = "ml/mock_data/demand_signals.csv"

    if not os.path.exists(path):
        return pd.DataFrame()

    return pd.read_csv(path, parse_dates=["signal_date"])


def load_lake_data() -> dict[str, pd.DataFrame]:
    sales = read_lake_table("fact_sales_raw")
    inventory = read_lake_table("fact_inventory_raw")
    expiry = read_lake_table("fact_expiry_alerts")
    returns = read_lake_table("fact_returns_raw")

    for df in [sales, inventory, expiry, returns]:
        if not df.empty:
            if "event_ts" in df.columns:
                df["event_ts"] = pd.to_datetime(df["event_ts"], errors="coerce")
            if "timestamp" in df.columns:
                df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
            if "ingestion_ts" in df.columns:
                df["ingestion_ts"] = pd.to_datetime(df["ingestion_ts"], errors="coerce")

    return {
        "sales": sales,
        "inventory": inventory,
        "expiry": expiry,
        "returns": returns,
    }


def lake_available(lake: dict[str, pd.DataFrame]) -> bool:
    return any(not df.empty for df in lake.values())


def build_inventory_snapshot(lake: dict[str, pd.DataFrame]) -> pd.DataFrame:
    inventory = lake["inventory"].copy()
    sales = lake["sales"].copy()
    expiry = lake["expiry"].copy()

    if inventory.empty:
        return pd.DataFrame()

    if "quantity_added" in inventory.columns:
        inventory["quantity_added"] = pd.to_numeric(
            inventory["quantity_added"], errors="coerce"
        ).fillna(0)

    stock = (
        inventory.groupby(["pharmacy_id", "drug_id", "drug_name"], as_index=False)
        ["quantity_added"]
        .sum()
        .rename(columns={"quantity_added": "total_restocked"})
    )

    if not sales.empty and "quantity_sold" in sales.columns:
        sales["quantity_sold"] = pd.to_numeric(
            sales["quantity_sold"], errors="coerce"
        ).fillna(0)

        sold = (
            sales.groupby(["pharmacy_id", "drug_id"], as_index=False)["quantity_sold"]
            .sum()
            .rename(columns={"quantity_sold": "total_sold"})
        )

        stock = stock.merge(sold, on=["pharmacy_id", "drug_id"], how="left")
    else:
        stock["total_sold"] = 0

    stock["total_sold"] = stock["total_sold"].fillna(0)
    stock["current_stock_estimate"] = (
        stock["total_restocked"] - stock["total_sold"]
    ).clip(lower=0)

    if not expiry.empty:
        if "quantity_at_risk" in expiry.columns:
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
        if col in stock.columns:
            stock[col] = stock[col].fillna(0)

    def status(row):
        current = row.get("current_stock_estimate", 0)
        at_risk = row.get("quantity_at_risk", 0)

        if current <= 0:
            return "out_of_stock"
        if current < 50:
            return "low_stock"
        if at_risk and at_risk > 500:
            return "expiry_risk"
        if current < 200:
            return "medium_stock"
        return "ok"

    stock["stock_status"] = stock.apply(status, axis=1)

    stock["demand_velocity"] = stock["total_sold"]
    stock["reorder_urgency_score"] = (
        stock["total_sold"] * 0.6
        + (stock["current_stock_estimate"] < 50).astype(int) * 50
        + stock["expiry_alerts"].fillna(0) * 5
    ).round(1)

    return stock.sort_values("reorder_urgency_score", ascending=False)


def show_overview(pharmacy="All"):
    st.title("Overview")

    lake = load_lake_data()

    if lake_available(lake):
        show_lake_overview(lake, pharmacy)
    else:
        show_mock_overview(pharmacy)


def show_lake_overview(lake: dict[str, pd.DataFrame], pharmacy="All"):
    st.caption(f"Source: Local Data Lake — `{LOCAL_WAREHOUSE_PATH}`")

    sales = lake["sales"].copy()
    inventory = lake["inventory"].copy()
    expiry = lake["expiry"].copy()
    returns = lake["returns"].copy()

    for name, df in {
        "sales": sales,
        "inventory": inventory,
        "expiry": expiry,
        "returns": returns,
    }.items():
        if pharmacy != "All" and not df.empty and "pharmacy_id" in df.columns:
            filtered = df[df["pharmacy_id"] == pharmacy]
            if name == "sales":
                sales = filtered
            elif name == "inventory":
                inventory = filtered
            elif name == "expiry":
                expiry = filtered
            elif name == "returns":
                returns = filtered

    snapshot = build_inventory_snapshot(
        {
            "sales": sales,
            "inventory": inventory,
            "expiry": expiry,
            "returns": returns,
        }
    )

    total_sales_events = len(sales)
    total_units_sold = int(sales["quantity_sold"].sum()) if not sales.empty else 0
    total_drugs = (
        pd.concat(
            [
                sales[["drug_id"]] if not sales.empty and "drug_id" in sales.columns else pd.DataFrame(),
                inventory[["drug_id"]] if not inventory.empty and "drug_id" in inventory.columns else pd.DataFrame(),
            ],
            ignore_index=True,
        )["drug_id"].nunique()
        if (not sales.empty or not inventory.empty)
        else 0
    )
    low_stock_items = (
        int(snapshot["stock_status"].isin(["low_stock", "out_of_stock"]).sum())
        if not snapshot.empty
        else 0
    )

    from dashboard.components.kpi_cards import show_kpi_row

    show_kpi_row(
        {
            "Total Drugs": {"value": total_drugs},
            "Sales Events": {"value": total_sales_events},
            "Units Sold": {"value": f"{total_units_sold:,}"},
            "Low Stock Items": {"value": low_stock_items},
        }
    )

    if not expiry.empty:
        st.warning(f"Expiry alerts detected: {len(expiry):,}")

    st.markdown("---")

    col1, col2 = st.columns(2)

    with col1:
        st.subheader("Stock Status")

        if not snapshot.empty:
            counts = snapshot["stock_status"].value_counts().reset_index()
            counts.columns = ["status", "count"]

            fig = px.pie(
                counts,
                names="status",
                values="count",
                color="status",
                color_discrete_map={
                    "ok": "#2ecc71",
                    "medium_stock": "#f39c12",
                    "low_stock": "#e74c3c",
                    "out_of_stock": "#c0392b",
                    "expiry_risk": "#8e44ad",
                },
            )

            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No inventory snapshot yet.")

    with col2:
        st.subheader("Sales Trend")

        if not sales.empty and "event_ts" in sales.columns:
            daily = (
                sales.dropna(subset=["event_ts"])
                .assign(sale_date=lambda x: x["event_ts"].dt.date)
                .groupby("sale_date", as_index=False)["quantity_sold"]
                .sum()
            )

            fig2 = px.line(
                daily,
                x="sale_date",
                y="quantity_sold",
                labels={"sale_date": "Date", "quantity_sold": "Units Sold"},
            )

            st.plotly_chart(fig2, use_container_width=True)
        else:
            st.info("No sales events yet.")


def show_inventory(pharmacy="All"):
    st.title("Inventory Status")

    lake = load_lake_data()

    if lake_available(lake):
        show_lake_inventory(lake, pharmacy)
    else:
        show_mock_inventory(pharmacy)


def show_lake_inventory(lake: dict[str, pd.DataFrame], pharmacy="All"):
    st.caption(f"Source: Local Data Lake — `{LOCAL_WAREHOUSE_PATH}`")

    if pharmacy != "All":
        for key, df in lake.items():
            if not df.empty and "pharmacy_id" in df.columns:
                lake[key] = df[df["pharmacy_id"] == pharmacy]

    snapshot = build_inventory_snapshot(lake)

    if snapshot.empty:
        st.error("No inventory data found in local data lake.")
        return

    cols_show = [
        c
        for c in [
            "pharmacy_id",
            "drug_id",
            "drug_name",
            "total_restocked",
            "total_sold",
            "current_stock_estimate",
            "stock_status",
            "expiry_alerts",
            "quantity_at_risk",
            "min_days_to_expiry",
            "demand_velocity",
            "reorder_urgency_score",
        ]
        if c in snapshot.columns
    ]

    st.dataframe(snapshot[cols_show], use_container_width=True)

    st.markdown("---")

    st.subheader("Estimated Stock Level by Drug")

    fig = px.bar(
        snapshot.sort_values("current_stock_estimate"),
        x="drug_id",
        y="current_stock_estimate",
        color="stock_status",
        barmode="group",
        facet_col="pharmacy_id" if snapshot["pharmacy_id"].nunique() > 1 else None,
        color_discrete_map={
            "ok": "#2ecc71",
            "medium_stock": "#f39c12",
            "low_stock": "#e74c3c",
            "out_of_stock": "#c0392b",
            "expiry_risk": "#8e44ad",
        },
        labels={
            "drug_id": "Drug",
            "current_stock_estimate": "Estimated Stock",
            "stock_status": "Status",
        },
    )

    st.plotly_chart(fig, use_container_width=True)

    st.markdown("---")

    st.subheader("Expiry Risk")

    risky = snapshot[
        (snapshot["expiry_alerts"].fillna(0) > 0)
        | (snapshot["quantity_at_risk"].fillna(0) > 0)
    ].copy()

    if risky.empty:
        st.success("No expiry risk detected.")
    else:
        fig2 = px.bar(
            risky.sort_values("quantity_at_risk", ascending=False),
            x="drug_id",
            y="quantity_at_risk",
            color="stock_status",
            labels={
                "drug_id": "Drug",
                "quantity_at_risk": "Quantity at Risk",
            },
        )

        st.plotly_chart(fig2, use_container_width=True)


def show_mock_overview(pharmacy="All"):
    df = load_mock_data()

    if df.empty:
        st.error("No data. Run: python -m ml.demand_forecasting.train")
        return

    if pharmacy != "All":
        df = df[df["pharmacy_id"] == pharmacy]

    from dashboard.components.alert_banner import show_alerts
    from dashboard.components.kpi_cards import show_kpi_row

    latest = (
        df.sort_values("signal_date")
        .groupby(["pharmacy_id", "drug_id"])
        .last()
        .reset_index()
    )

    show_kpi_row(
        {
            "Total Drugs": {"value": df["drug_id"].nunique()},
            "Pharmacies": {"value": df["pharmacy_id"].nunique()},
            "Low Stock Items": {
                "value": int((latest["stock_status"] == "low").sum())
            },
            "Avg Daily Sales": {"value": f"{df['daily_qty_sold'].mean():.1f}"},
        }
    )

    show_alerts(latest)

    st.markdown("---")

    col1, col2 = st.columns(2)

    with col1:
        st.subheader("Stock Status")

        counts = latest["stock_status"].value_counts().reset_index()
        counts.columns = ["status", "count"]

        fig = px.pie(
            counts,
            names="status",
            values="count",
            color="status",
            color_discrete_map={
                "ok": "#2ecc71",
                "medium_stock": "#f39c12",
                "low": "#e74c3c",
                "low_stock": "#e74c3c",
                "out_of_stock": "#c0392b",
            },
        )

        st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("Daily Sales Trend")

        daily = df.groupby("signal_date")["daily_qty_sold"].sum().reset_index()

        fig2 = px.line(daily, x="signal_date", y="daily_qty_sold")

        st.plotly_chart(fig2, use_container_width=True)


def show_mock_inventory(pharmacy="All"):
    df = load_mock_data()

    if df.empty:
        st.error("No data.")
        return

    if pharmacy != "All":
        df = df[df["pharmacy_id"] == pharmacy]

    latest = (
        df.sort_values("signal_date")
        .groupby(["pharmacy_id", "drug_id"])
        .last()
        .reset_index()
    )

    cols_show = [
        c
        for c in [
            "pharmacy_id",
            "drug_id",
            "current_stock",
            "stock_status",
            "demand_velocity",
            "reorder_urgency_score",
        ]
        if c in latest.columns
    ]

    st.dataframe(latest[cols_show], use_container_width=True)

    st.markdown("---")

    st.subheader("Stock Level by Drug")

    fig = px.bar(
        latest.sort_values("current_stock"),
        x="drug_id",
        y="current_stock",
        color="stock_status",
        barmode="group",
        facet_col="pharmacy_id",
        color_discrete_map={
            "ok": "#2ecc71",
            "medium_stock": "#f39c12",
            "low": "#e74c3c",
            "low_stock": "#e74c3c",
            "out_of_stock": "#c0392b",
        },
    )

    st.plotly_chart(fig, use_container_width=True)