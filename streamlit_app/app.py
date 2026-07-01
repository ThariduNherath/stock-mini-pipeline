"""
Reporting & UI layer: polls the Postgres warehouse directly and
auto-refreshes, so it always reflects whatever the Airflow DAG last loaded.
Run standalone (outside Docker) with: streamlit run app.py
"""
import os
import time

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine, text

DB_USER = os.environ.get("WAREHOUSE_DB_USER", "stockuser")
DB_PASSWORD = os.environ.get("WAREHOUSE_DB_PASSWORD", "stockpass")
DB_HOST = os.environ.get("WAREHOUSE_DB_HOST", "localhost")
DB_PORT = os.environ.get("WAREHOUSE_DB_PORT", "5433")
DB_NAME = os.environ.get("WAREHOUSE_DB_NAME", "stock_warehouse")

ENGINE_URL = f"postgresql+psycopg2://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
REFRESH_SECONDS = 30

st.set_page_config(page_title="Stock Mini-Batch Pipeline", layout="wide")
st.title("📈 Automated Stock Market Mini-Batch Pipeline")


@st.cache_resource
def get_engine():
    return create_engine(ENGINE_URL)


def load_data() -> pd.DataFrame:
    query = text("""
        SELECT symbol, event_timestamp, close_price, moving_avg_5, pct_change, volatility_pct
        FROM stock_metrics
        ORDER BY event_timestamp ASC
    """)
    with get_engine().connect() as conn:
        return pd.read_sql(query, conn)


def load_alerts() -> pd.DataFrame:
    query = text("SELECT * FROM pipeline_alerts ORDER BY created_at DESC LIMIT 20")
    with get_engine().connect() as conn:
        return pd.read_sql(query, conn)


df = load_data()

if df.empty:
    st.info("No data yet — wait for the Airflow DAG's first run, or trigger it manually from the Airflow UI.")
else:
    symbols = sorted(df["symbol"].unique())
    selected = st.multiselect("Symbols", symbols, default=symbols)
    filtered = df[df["symbol"].isin(selected)]

    price_fig = px.line(
        filtered, x="event_timestamp", y="close_price", color="symbol",
        title="Close Price Over Time",
    )
    st.plotly_chart(price_fig, use_container_width=True)

    ma_fig = px.line(
        filtered, x="event_timestamp", y="moving_avg_5", color="symbol",
        title="5-Tick Moving Average",
    )
    st.plotly_chart(ma_fig, use_container_width=True)

    latest = filtered.sort_values("event_timestamp").groupby("symbol").tail(1)
    st.subheader("Latest Snapshot")
    st.dataframe(latest, use_container_width=True)

    st.subheader("🚨 Recent Alerts")
    st.dataframe(load_alerts(), use_container_width=True)

st.caption(f"Auto-refreshing every {REFRESH_SECONDS}s — last loaded {pd.Timestamp.now():%H:%M:%S}")
time.sleep(REFRESH_SECONDS)
st.rerun()
