import os
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st


LOCAL_WAREHOUSE_PATH = os.getenv("LOCAL_WAREHOUSE_PATH", "/app/data_lake/raw")


@st.cache_data(ttl=30)
def load_sales_from_lake() -> pd.DataFrame:
    table_path = Path(LOCAL_WAREHOUSE_PATH) / "fact_sales_raw"

    if not table_path.exists():
        return pd.DataFrame()

    files = list(table_path.glob("*.parquet"))
    if not files:
        return pd.DataFrame()

    df = pd.read_parquet(table_path)

    if "event_ts" in df.columns:
        df["event_ts"] = pd.to_datetime(df["event_ts"], errors="coerce")

    if "timestamp" in df.columns:
        df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")

    if "quantity_sold" in df.columns:
        df["quantity_sold"] = pd.to_numeric(df["quantity_sold"], errors="coerce").fillna(0)

    if "unit_price" in df.columns:
        df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce").fillna(0)

    df["sales_amount"] = df["quantity_sold"] * df["unit_price"]

    return df


@st.cache_data(ttl=60)
def load_mock_data() -> pd.DataFrame:
    path = "ml/mock_data/demand_signals.csv"

    if not os.path.exists(path):
        return pd.DataFrame()

    return pd.read_csv(path, parse_dates=["signal_date"])


def load_data() -> tuple[pd.DataFrame, str]:
    lake_df = load_sales_from_lake()

    if not lake_df.empty:
        return lake_df, "lake"

    mock_df = load_mock_data()

    if not mock_df.empty:
        return mock_df, "mock"

    return pd.DataFrame(), "empty"


def show_sales(pharmacy="All"):
    st.title("📈 Sales Analytics")

    df, source = load_data()

    if df.empty:
        st.error("No sales data found.")
        return

    if source == "lake":
        st.caption(f"Source: Local Data Lake — `{LOCAL_WAREHOUSE_PATH}/fact_sales_raw`")
    else:
        st.caption("Source: Mock CSV — `ml/mock_data/demand_signals.csv`")

    if pharmacy != "All" and "pharmacy_id" in df.columns:
        df = df[df["pharmacy_id"] == pharmacy]

    if df.empty:
        st.warning("No data for the selected pharmacy.")
        return

    if source == "lake":
        show_lake_sales(df)
    else:
        show_mock_sales(df)


def show_lake_sales(df: pd.DataFrame):
    col1, col2, col3 = st.columns(3)

    total_units = int(df["quantity_sold"].sum()) if "quantity_sold" in df.columns else 0
    total_revenue = float(df["sales_amount"].sum()) if "sales_amount" in df.columns else 0
    total_events = len(df)

    col1.metric("Total Units Sold", f"{total_units:,}")
    col2.metric("Total Revenue", f"{total_revenue:,.2f}")
    col3.metric("Sales Events", f"{total_events:,}")

    st.markdown("---")

    col_left, col_right = st.columns([2, 1])

    with col_left:
        st.subheader("Sales Over Time")

        if "event_ts" in df.columns:
            daily = (
                df.dropna(subset=["event_ts"])
                .assign(sale_date=lambda x: x["event_ts"].dt.date)
                .groupby(["sale_date", "drug_id"], as_index=False)["quantity_sold"]
                .sum()
            )

            fig = px.line(
                daily,
                x="sale_date",
                y="quantity_sold",
                color="drug_id",
                labels={
                    "quantity_sold": "Units",
                    "sale_date": "Date",
                    "drug_id": "Drug",
                },
            )

            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("event_ts column not found.")

    with col_right:
        st.subheader("Top Drugs by Units")

        top = (
            df.groupby("drug_id", as_index=False)["quantity_sold"]
            .sum()
            .sort_values("quantity_sold", ascending=False)
            .head(10)
        )

        fig2 = px.bar(
            top,
            x="quantity_sold",
            y="drug_id",
            orientation="h",
            labels={
                "quantity_sold": "Total Units",
                "drug_id": "Drug",
            },
        )

        st.plotly_chart(fig2, use_container_width=True)

    st.markdown("---")

    st.subheader("Revenue by Drug")

    if "sales_amount" in df.columns:
        revenue = (
            df.groupby("drug_id", as_index=False)["sales_amount"]
            .sum()
            .sort_values("sales_amount", ascending=False)
            .head(10)
        )

        fig3 = px.bar(
            revenue,
            x="drug_id",
            y="sales_amount",
            labels={
                "drug_id": "Drug",
                "sales_amount": "Revenue",
            },
        )

        st.plotly_chart(fig3, use_container_width=True)

    st.markdown("---")

    st.subheader("Raw Sales Events")

    display_cols = [
        col for col in [
            "event_id",
            "pharmacy_id",
            "event_ts",
            "drug_id",
            "drug_name",
            "quantity_sold",
            "unit_price",
            "sales_amount",
            "prescription",
            "ingestion_ts",
        ]
        if col in df.columns
    ]

    st.dataframe(
        df[display_cols].sort_values(
            "event_ts", ascending=False
        ).head(200) if "event_ts" in df.columns else df.head(200),
        use_container_width=True,
    )


def show_mock_sales(df: pd.DataFrame):
    col1, col2 = st.columns([2, 1])

    with col1:
        st.subheader("Sales Over Time by Drug")

        daily = (
            df.groupby(["signal_date", "drug_id"])["daily_qty_sold"]
            .sum()
            .reset_index()
        )

        fig = px.line(
            daily,
            x="signal_date",
            y="daily_qty_sold",
            color="drug_id",
            labels={
                "daily_qty_sold": "Units",
                "signal_date": "Date",
            },
        )

        st.plotly_chart(fig, use_container_width=True)

    with col2:
        st.subheader("Top Drugs by Sales")

        top = (
            df.groupby("drug_id")["daily_qty_sold"]
            .sum()
            .sort_values(ascending=False)
            .reset_index()
        )

        fig2 = px.bar(
            top,
            x="daily_qty_sold",
            y="drug_id",
            orientation="h",
            labels={
                "daily_qty_sold": "Total Units",
                "drug_id": "Drug",
            },
        )

        st.plotly_chart(fig2, use_container_width=True)

    st.markdown("---")

    st.subheader("Sales Heatmap — Day of Week vs Drug")

    pivot = df.pivot_table(
        values="daily_qty_sold",
        index="day_of_week",
        columns="drug_id",
        aggfunc="mean",
    ).round(1)

    day_map = {
        0: "Mon",
        1: "Tue",
        2: "Wed",
        3: "Thu",
        4: "Fri",
        5: "Sat",
        6: "Sun",
    }

    pivot.index = [day_map.get(d, d) for d in pivot.index]

    fig3 = px.imshow(
        pivot,
        color_continuous_scale="Blues",
        aspect="auto",
        labels={"color": "Avg Units"},
    )

    st.plotly_chart(fig3, use_container_width=True)

    st.markdown("---")

    st.subheader("Raw Data")

    st.dataframe(df.tail(100), use_container_width=True)