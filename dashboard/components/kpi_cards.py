import streamlit as st


def kpi_card(label, value, delta=None, color="normal"):
    st.metric(label=label, value=value, delta=delta)


def show_kpi_row(data: dict):
    cols = st.columns(len(data))

    for col, (label, info) in zip(cols, data.items()):
        with col:
            kpi_card(
                label=label,
                value=info.get("value", "--"),
                delta=info.get("delta", None),
            )
