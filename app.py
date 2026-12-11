"""Streamlit Observability & Gold Mart Console for medallion-lakehouse-etl."""

from __future__ import annotations

from datetime import date

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

from medallion_lakehouse_etl.config import Settings
from medallion_lakehouse_etl.lineage import get_lineage_graph, get_pipeline_runs
from medallion_lakehouse_etl.pipeline import run_backfill
from medallion_lakehouse_etl.reporter import generate_quality_report

st.set_page_config(page_title="Medallion Lakehouse ETL", layout="wide")
st.title("Medallion Lakehouse ETL Console")
st.caption("Idempotent Bronze -> Silver (+ Quarantine) -> Gold Lakehouse built on Polars, DuckDB & Parquet")

with st.sidebar:
    st.header("Pipeline Controls")
    api_key = st.text_input("Gemini API Key (optional)", type="password")
    start_date = st.date_input("Start Date", value=date(2026, 12, 1))
    days = st.slider("Batch Days", min_value=3, max_value=14, value=7)
    inject_anomaly = st.checkbox("Inject Day-6 Refund Anomaly", value=True)
    settings = Settings.from_env(api_key_override=api_key or None)

    if st.button("Run / Backfill Pipeline", type="primary", width="stretch"):
        anomaly_idx = min(5, days - 1) if inject_anomaly else None
        run_backfill(start_date, days, settings, anomaly_day_offset=anomaly_idx)
        st.success(f"Processed {days} partition(s) idempotently.")

if not settings.warehouse_db.exists():
    run_backfill(date(2026, 12, 1), 7, settings, anomaly_day_offset=5)

conn = duckdb.connect(str(settings.warehouse_db), read_only=True)
try:
    daily_df = conn.execute("SELECT * FROM gold_daily_revenue ORDER BY order_date").df()
    cat_df = conn.execute("SELECT * FROM gold_category_performance ORDER BY net_revenue_thb DESC").df()
    dq_df = conn.execute("SELECT * FROM gold_data_quality_daily ORDER BY batch_date").df()
    quarantine_df = conn.execute(
        "SELECT rejection_reason, COUNT(*) AS rejected_count FROM quarantine_orders "
        "GROUP BY rejection_reason ORDER BY rejected_count DESC"
    ).df()
finally:
    conn.close()

report = generate_quality_report(settings)

tab_gold, tab_dq, tab_lineage, tab_ai = st.tabs(
    ["Gold Revenue Marts", "Data Quality & Quarantine", "Lineage & Run Ledger", "AI Anomaly Report"]
)

with tab_gold:
    k1, k2, k3 = st.columns(3)
    k1.metric("Total Paid Orders", f"{int(daily_df['paid_orders'].sum()):,}")
    k2.metric("Total Net Revenue (THB)", f"{daily_df['net_revenue_thb'].sum():,.2f}")
    k3.metric("Avg Order Value (THB)", f"{daily_df['avg_order_value_thb'].mean():,.2f}")

    st.plotly_chart(
        px.line(daily_df, x="order_date", y="net_revenue_thb", markers=True, title="Gold Daily Net Revenue (THB)"),
        width="stretch",
    )
    st.plotly_chart(
        px.bar(cat_df, x="category", y="net_revenue_thb", color="region", title="Net Revenue by Category & Region"),
        width="stretch",
    )
    st.dataframe(daily_df, width="stretch")

with tab_dq:
    c1, c2 = st.columns(2)
    c1.plotly_chart(
        px.line(dq_df, x="batch_date", y="pass_rate_pct", markers=True, title="Contract Pass Rate (%)"),
        width="stretch",
    )
    c2.plotly_chart(
        px.bar(quarantine_df, x="rejection_reason", y="rejected_count", title="Quarantine Rejection Breakdown"),
        width="stretch",
    )
    st.dataframe(dq_df, width="stretch")

with tab_lineage:
    st.subheader("Medallion DAG Lineage")
    st.dataframe(pd.DataFrame(get_lineage_graph()), width="stretch")
    st.subheader("Pipeline Run Ledger")
    st.dataframe(pd.DataFrame(get_pipeline_runs(settings, limit=30)), width="stretch")

with tab_ai:
    st.info(f"Report Mode: {report['mode'].upper()}")
    st.write(report["summary"])
    if report["anomalies"]:
        st.subheader("Detected Statistical Anomalies (Z-Score)")
        st.dataframe(pd.DataFrame(report["anomalies"]), width="stretch")
