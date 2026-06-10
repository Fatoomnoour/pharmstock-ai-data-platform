import os
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st


LOCAL_WAREHOUSE_PATH = os.getenv("LOCAL_WAREHOUSE_PATH", "/app/data_lake/raw")


@st.cache_data(ttl=30)
def load_sales_history_from_lake() -> pd.DataFrame:
    table_path = Path(LOCAL_WAREHOUSE_PATH) / "fact_sales_raw"

    if not table_path.exists():
        return pd.DataFrame()

    files = list(table_path.glob("*.parquet"))
    if not files:
        return pd.DataFrame()

    df = pd.read_parquet(table_path)

    if "event_ts" in df.columns:
        df["event_ts"] = pd.to_datetime(df["event_ts"], errors="coerce")

    if "quantity_sold" in df.columns:
        df["quantity_sold"] = pd.to_numeric(
            df["quantity_sold"], errors="coerce"
        ).fillna(0)

    return df


@st.cache_data(ttl=60)
def load_mock_history() -> pd.DataFrame:
    hist_path = "ml/mock_data/demand_signals.csv"

    if not os.path.exists(hist_path):
        return pd.DataFrame()

    return pd.read_csv(hist_path, parse_dates=["signal_date"])


@st.cache_data(ttl=60)
def load_forecast() -> pd.DataFrame:
    fc_path = "ml/mock_data/forecasts.csv"

    if not os.path.exists(fc_path):
        return pd.DataFrame()

    return pd.read_csv(fc_path, parse_dates=["forecast_date"])


def build_history() -> tuple[pd.DataFrame, str]:
    lake = load_sales_history_from_lake()

    if not lake.empty:
        hist = (
            lake.dropna(subset=["event_ts"])
            .assign(signal_date=lambda x: x["event_ts"].dt.date)
            .groupby(["pharmacy_id", "drug_id", "signal_date"], as_index=False)[
                "quantity_sold"
            ]
            .sum()
            .rename(columns={"quantity_sold": "daily_qty_sold"})
        )

        hist["signal_date"] = pd.to_datetime(hist["signal_date"])
        return hist, "lake"

    mock = load_mock_history()

    if not mock.empty:
        return mock, "mock"

    return pd.DataFrame(), "empty"


def show_forecast(pharmacy="All"):
    st.title("🤖 Demand Forecast")

    fc = load_forecast()
    hist, source = build_history()

    if fc.empty:
        st.warning("No forecast data yet.")
        st.code("python -m ml.demand_forecasting.predict")
        return

    if hist.empty:
        st.warning("No historical sales data found.")
        return

    if source == "lake":
        st.caption(f"Historical source: Local Data Lake — `{LOCAL_WAREHOUSE_PATH}/fact_sales_raw`")
    else:
        st.caption("Historical source: Mock CSV — `ml/mock_data/demand_signals.csv`")

    if pharmacy != "All":
        if "pharmacy_id" in fc.columns:
            fc = fc[fc["pharmacy_id"] == pharmacy]
        if "pharmacy_id" in hist.columns:
            hist = hist[hist["pharmacy_id"] == pharmacy]

    if fc.empty:
        st.warning("No forecast rows for the selected pharmacy.")
        return

    if hist.empty:
        st.warning("No historical rows for the selected pharmacy.")
        return

    drug_list = sorted(fc["drug_id"].dropna().unique().tolist())

    if not drug_list:
        st.warning("No drugs found in forecast data.")
        return

    selected_drug = st.selectbox("Select Drug", drug_list)

    fc_drug = fc[fc["drug_id"] == selected_drug].copy()

    hist_drug = (
        hist[hist["drug_id"] == selected_drug]
        .groupby("signal_date", as_index=False)["daily_qty_sold"]
        .mean()
        .sort_values("signal_date")
    )

    fig = go.Figure()

    if not hist_drug.empty:
        fig.add_trace(
            go.Scatter(
                x=hist_drug["signal_date"],
                y=hist_drug["daily_qty_sold"],
                name="Historical",
                mode="lines+markers",
            )
        )

    fig.add_trace(
        go.Scatter(
            x=fc_drug["forecast_date"],
            y=fc_drug["predicted_qty"],
            name="Forecast",
            mode="lines+markers",
            line=dict(dash="dash"),
        )
    )

    fig.update_layout(
        title=f"Demand Forecast — {selected_drug}",
        xaxis_title="Date",
        yaxis_title="Units",
        hovermode="x unified",
    )

    st.plotly_chart(fig, use_container_width=True)

    st.markdown("---")

    col1, col2, col3 = st.columns(3)

    with col1:
        st.metric(
            "Avg Forecast/Day",
            f"{fc_drug['predicted_qty'].mean():.1f} units",
        )

    with col2:
        st.metric(
            "Peak Forecast",
            f"{fc_drug['predicted_qty'].max():.0f} units",
        )

    with col3:
        st.metric(
            "30-day Total Est.",
            f"{fc_drug['predicted_qty'].sum():.0f} units",
        )

    st.markdown("---")

    st.subheader("Historical vs Forecast Data")

    left, right = st.columns(2)

    with left:
        st.markdown("**Recent Historical Sales**")
        st.dataframe(
            hist_drug.sort_values("signal_date", ascending=False).head(30),
            use_container_width=True,
        )

    with right:
        st.markdown("**Forecast Table**")
        cols = [
            c
            for c in [
                "forecast_date",
                "predicted_qty",
                "predicted_rounded",
                "pharmacy_id",
                "drug_id",
            ]
            if c in fc_drug.columns
        ]

        st.dataframe(
            fc_drug[cols].sort_values("forecast_date").head(60),
            use_container_width=True,
        )