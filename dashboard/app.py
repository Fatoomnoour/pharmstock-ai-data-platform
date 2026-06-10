import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import streamlit as st

st.set_page_config(
    page_title="PharmStock Dashboard",
    page_icon="💊",
    layout="wide",
    initial_sidebar_state="expanded",
)

# Hide Streamlit auto-pages navigation.
# We use our own sidebar radio navigation below.
st.markdown(
    """
    <style>
    [data-testid="stSidebarNav"] {
        display: none;
    }
    </style>
    """,
    unsafe_allow_html=True,
)

st.sidebar.title("💊 PharmStock")
st.sidebar.markdown("---")

page = st.sidebar.radio(
    "Navigation",
    [
        "Overview",
        "Inventory",
        "Sales",
        "Forecast",
        "AI Assistant",
    ],
)

pharmacies = ["All", "PH001", "PH002", "PH003"]
selected = st.sidebar.selectbox("Pharmacy", pharmacies)
st.session_state["pharmacy"] = selected

with st.sidebar:
    st.markdown("---")

    if st.button("🔄 Refresh Data", width="stretch"):
        st.cache_data.clear()
        st.rerun()

if page == "Overview":
    from dashboard.pages.inventory import show_overview

    show_overview(selected)

elif page == "Inventory":
    from dashboard.pages.inventory import show_inventory

    show_inventory(selected)

elif page == "Sales":
    from dashboard.pages.sales import show_sales

    show_sales(selected)

elif page == "Forecast":
    from dashboard.pages.forecasting import show_forecast

    show_forecast(selected)

elif page == "AI Assistant":
    from dashboard.pages.chatbot_ui import show_chatbot

    show_chatbot()