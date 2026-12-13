"""DataFlow warehouse analytics dashboard."""

from pathlib import Path
import json
import pandas as pd
import streamlit as st


st.set_page_config(page_title="DataFlow | Warehouse Analytics", layout="wide")
st.title("DataFlow — E-Commerce Data Engineering Platform")
st.caption("Incremental multi-source ELT warehouse (seeded Olist-shaped demo). Run `python -m dataflow.cli demo` to refresh.")

mart_path = Path("exports/olist_marts.csv")
quality_path = Path("data/warehouse/quality_report.json")

if not mart_path.exists():
    st.info("No warehouse marts found yet. Run `python -m dataflow.cli demo` first.")
    st.stop()

df = pd.read_csv(mart_path)
k1, k2, k3, k4 = st.columns(4)
k1.metric("Orders in mart", f"{df['order_id'].nunique():,}")
k2.metric("GMV (USD)", f"${df['price_usd'].sum():,.2f}")
k3.metric("On-time delivery %", f"{(1 - df['is_late'].mean()) * 100:.1f}%")
k4.metric("Avg review score", f"{df['review_score'].mean():.2f} / 5")

st.subheader("Delivery Delay vs Review Score")
st.bar_chart(df.groupby("is_late")["review_score"].mean())

st.subheader("GMV (USD) by Category")
st.bar_chart(df.groupby("product_category")["price_usd"].sum().sort_values(ascending=False))

if quality_path.exists():
    st.subheader("Incremental Batch Quality Log")
    st.dataframe(pd.DataFrame(json.loads(quality_path.read_text(encoding="utf-8"))), hide_index=True, width="stretch")
