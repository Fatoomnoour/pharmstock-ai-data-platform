import pandas as pd
import streamlit as st


def show_alerts(df: pd.DataFrame):

    if df is None or len(df) == 0:
        return

    if "stock_status" in df.columns:
        critical = df[df["stock_status"] == "out_of_stock"]
        low = df[df["stock_status"].isin(["low", "low_stock"])]
    else:
        critical = pd.DataFrame()
        low = pd.DataFrame()

    if len(critical) > 0:
        st.error(
            f"🚨 {len(critical)} drugs OUT OF STOCK — immediate action required"
        )

    if len(low) > 0:
        st.warning(
            f"⚠️ {len(low)} drugs LOW STOCK — reorder soon"
        )

    if len(critical) == 0 and len(low) == 0:
        st.success("✅ All stock levels healthy")
