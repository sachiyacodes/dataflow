"""Thin adapter for real Olist Kaggle CSVs: maps columns and splits into monthly drops for the shared loader."""

from __future__ import annotations

import json
from pathlib import Path
import pandas as pd


def prepare_olist_monthly_drops(raw_dir: Path, out_dir: Path) -> list[str]:
    """Read unpacked Olist CSVs from raw_dir, map to canonical schema (no rule loosening), and write YYYY-MM drops."""
    orders = pd.read_csv(raw_dir / "olist_orders_dataset.csv")
    items = pd.read_csv(raw_dir / "olist_order_items_dataset.csv")
    customers = pd.read_csv(raw_dir / "olist_customers_dataset.csv")[["customer_id", "customer_state"]]
    sellers = pd.read_csv(raw_dir / "olist_sellers_dataset.csv")[["seller_id", "seller_state"]]
    products = pd.read_csv(raw_dir / "olist_products_dataset.csv")[["product_id", "product_category_name"]]
    payments = (
        pd.read_csv(raw_dir / "olist_order_payments_dataset.csv")
        .sort_values("payment_sequential")
        .drop_duplicates("order_id")[["order_id", "payment_type"]]
    )
    reviews = (
        pd.read_csv(raw_dir / "olist_order_reviews_dataset.csv")
        .drop_duplicates("order_id")[["order_id", "review_score"]]
    )

    ord_df = (
        orders.merge(customers, on="customer_id", how="left")
        .merge(payments, on="order_id", how="left")
        .merge(reviews, on="order_id", how="left")
    )[
        [
            "order_id", "customer_id", "customer_state", "order_status",
            "order_purchase_timestamp", "order_delivered_customer_date",
            "order_estimated_delivery_date", "payment_type", "review_score",
        ]
    ]
    ord_df["month"] = ord_df["order_purchase_timestamp"].astype(str).str.slice(0, 7)

    itm_df = (
        items.merge(products, on="product_id", how="left")
        .merge(sellers, on="seller_id", how="left")
        .rename(columns={"product_category_name": "product_category", "price": "price_brl", "freight_value": "freight_brl"})
    )[
        [
            "order_id", "order_item_id", "product_id", "product_category",
            "seller_id", "seller_state", "price_brl", "freight_brl",
        ]
    ]
    itm_df["product_category"] = itm_df["product_category"].fillna("unknown")
    itm_df["seller_state"] = itm_df["seller_state"].fillna("XX")

    months = sorted(ord_df["month"].dropna().unique().tolist())
    for m in months:
        m_dir = out_dir / m
        m_dir.mkdir(parents=True, exist_ok=True)
        m_ord = ord_df[ord_df["month"] == m].drop(columns="month")
        m_itm = itm_df[itm_df["order_id"].isin(set(m_ord["order_id"]))]
        m_ord.to_csv(m_dir / "orders.csv", index=False)
        m_itm.to_csv(m_dir / "order_items.csv", index=False)
        # Fixed 5.0 BRL per USD for every date. This is a placeholder, not a real 2016-2018 exchange rate, so
        # USD amounts in the marts are only BRL / 5. Use the BRL columns for any real figure.
        dates = pd.to_datetime(m_ord["order_purchase_timestamp"], errors="coerce").dropna().dt.strftime("%Y-%m-%d").unique()
        pd.DataFrame({"rate_date": sorted(dates), "brl_per_usd": 5.0}).to_csv(m_dir / "fx_rates.csv", index=False)
        (m_dir / "status_events.json").write_text(json.dumps([]), encoding="utf-8")
    return months
