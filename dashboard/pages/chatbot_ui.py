import os
from pathlib import Path

import pandas as pd
import streamlit as st


LOCAL_WAREHOUSE_PATH = os.getenv("LOCAL_WAREHOUSE_PATH", "/app/data_lake/raw")


@st.cache_data(ttl=30)
def read_table(table_name: str) -> pd.DataFrame:
    path = Path(LOCAL_WAREHOUSE_PATH) / table_name

    if not path.exists():
        return pd.DataFrame()

    files = list(path.glob("*.parquet"))
    if not files:
        return pd.DataFrame()

    try:
        df = pd.read_parquet(path)
    except Exception:
        return pd.DataFrame()

    if "event_ts" in df.columns:
        df["event_ts"] = pd.to_datetime(df["event_ts"], errors="coerce")

    if "ingestion_ts" in df.columns:
        df["ingestion_ts"] = pd.to_datetime(df["ingestion_ts"], errors="coerce")

    return df


def local_data_answer(prompt: str) -> str | None:
    q = prompt.lower()

    sales = read_table("fact_sales_raw")
    inventory = read_table("fact_inventory_raw")
    expiry = read_table("fact_expiry_alerts")
    returns = read_table("fact_returns_raw")

    if any(word in q for word in ["expiry", "expire", "expired", "صلاحية", "منتهي"]):
        if expiry.empty:
            return "No expiry risk data found yet."

        if "quantity_at_risk" in expiry.columns:
            expiry["quantity_at_risk"] = pd.to_numeric(
                expiry["quantity_at_risk"], errors="coerce"
            ).fillna(0)

        summary = (
            expiry.groupby(["pharmacy_id", "drug_id", "drug_name"], as_index=False)
            .agg(
                alerts=("event_id", "count"),
                quantity_at_risk=("quantity_at_risk", "sum"),
                min_days_to_expiry=("days_to_expiry", "min"),
            )
            .sort_values(["quantity_at_risk", "alerts"], ascending=False)
            .head(8)
        )

        lines = ["Drugs with expiry risk:"]
        for _, r in summary.iterrows():
            lines.append(
                f"- {r['drug_id']} ({r.get('drug_name', 'Unknown')}) at {r['pharmacy_id']}: "
                f"{int(r['quantity_at_risk'])} units at risk, "
                f"{int(r['alerts'])} alerts, min {int(r['min_days_to_expiry'])} days to expiry."
            )
        return "\n".join(lines)

    if any(word in q for word in ["sells the most", "top selling", "best selling", "most sold", "اكتر", "الأكثر"]):
        if sales.empty:
            return "No sales data found yet."

        sales["quantity_sold"] = pd.to_numeric(
            sales["quantity_sold"], errors="coerce"
        ).fillna(0)

        top = (
            sales.groupby(["drug_id", "drug_name"], as_index=False)["quantity_sold"]
            .sum()
            .sort_values("quantity_sold", ascending=False)
            .head(5)
        )

        lines = ["Top selling drugs by units:"]
        for _, r in top.iterrows():
            lines.append(
                f"- {r['drug_id']} ({r.get('drug_name', 'Unknown')}): "
                f"{int(r['quantity_sold'])} units sold."
            )
        return "\n".join(lines)

    if any(word in q for word in ["reorder", "need reorder", "low stock", "stock status", "مخزون", "ناقص"]):
        if inventory.empty:
            return "No inventory data found yet."

        inventory["quantity_added"] = pd.to_numeric(
            inventory.get("quantity_added", 0), errors="coerce"
        ).fillna(0)

        stock = (
            inventory.groupby(["pharmacy_id", "drug_id", "drug_name"], as_index=False)[
                "quantity_added"
            ]
            .sum()
            .rename(columns={"quantity_added": "total_restocked"})
        )

        if not sales.empty:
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

        low = stock.sort_values("current_stock_estimate").head(8)

        lines = ["Lowest estimated stock items:"]
        for _, r in low.iterrows():
            status = "REORDER" if r["current_stock_estimate"] < 50 else "OK"
            lines.append(
                f"- {r['drug_id']} ({r.get('drug_name', 'Unknown')}) at {r['pharmacy_id']}: "
                f"estimated stock {int(r['current_stock_estimate'])}, "
                f"sold {int(r['total_sold'])}, restocked {int(r['total_restocked'])} — {status}."
            )
        return "\n".join(lines)

    if any(word in q for word in ["summarize", "today", "sales summary", "ملخص"]):
        if sales.empty:
            return "No sales data found yet."

        sales["quantity_sold"] = pd.to_numeric(
            sales["quantity_sold"], errors="coerce"
        ).fillna(0)
        sales["unit_price"] = pd.to_numeric(
            sales["unit_price"], errors="coerce"
        ).fillna(0)
        sales["revenue"] = sales["quantity_sold"] * sales["unit_price"]

        total_units = int(sales["quantity_sold"].sum())
        revenue = float(sales["revenue"].sum())
        events = len(sales)
        drugs = sales["drug_id"].nunique()

        return (
            f"Sales summary:\n"
            f"- Events: {events:,}\n"
            f"- Units sold: {total_units:,}\n"
            f"- Revenue estimate: {revenue:,.2f}\n"
            f"- Unique drugs sold: {drugs}"
        )

    return None


def show_chatbot():
    st.title("💬 PharmStock AI Assistant")

    warehouse_mode = os.getenv("WAREHOUSE_MODE", "local")
    local_path = os.getenv("LOCAL_WAREHOUSE_PATH", "/app/data_lake/raw")

    st.caption(
        "Local RAG-style assistant — no API needed. "
        "Ask about stock, drugs, symptoms, sales, or forecasts."
    )

    if warehouse_mode == "local":
        st.info(f"Running in local mode. Data source: `{local_path}`")

    if "chat_history" not in st.session_state:
        st.session_state.chat_history = []

    if "bot_loaded" not in st.session_state:
        st.session_state.bot_loaded = False
        st.session_state.bot = None

    if not st.session_state.bot_loaded:
        try:
            from rag.chatbot import PharmacyBot
            st.session_state.bot = PharmacyBot()
        except Exception:
            st.session_state.bot = None
        finally:
            st.session_state.bot_loaded = True

    for msg in st.session_state.chat_history:
        with st.chat_message(msg["role"]):
            st.write(msg["content"])

    prompt = st.chat_input("Ask about stock, drugs, sales, forecasts...")

    if prompt:
        add_message(prompt)

    st.markdown("**📝 Example questions:**")

    examples = [
        "Which drugs need reorder?",
        "Which drug sells the most?",
        "Show stock status for PH001",
        "Which drugs have expiry risk?",
        "Summarize today's sales",
        "عندي صداع ايش اخذ دواء؟",
        "باندول",
        "ايش علاج الحساسيه؟",
    ]

    for ex in examples:
        if st.button(ex, key=f"example_{ex}", width="stretch"):
            add_message(ex)

    st.markdown("---")

    if st.button("🗑️ Clear Chat", width="stretch"):
        st.session_state.chat_history = []
        st.rerun()


def add_message(prompt: str):
    st.session_state.chat_history.append({"role": "user", "content": prompt})

    answer = answer_prompt(prompt)

    st.session_state.chat_history.append({"role": "assistant", "content": answer})

    st.rerun()


def answer_prompt(prompt: str) -> str:
    data_answer = local_data_answer(prompt)

    if data_answer:
        return data_answer

    bot = st.session_state.get("bot")

    if bot is None:
        return (
            "I can answer dashboard data questions now, but the RAG knowledge assistant "
            "is unavailable. Try questions about sales, stock, reorder, or expiry risk."
        )

    try:
        return bot.chat(prompt)
    except Exception as e:
        return f"Assistant error: {e}"