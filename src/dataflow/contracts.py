"""Schema validation contracts with explicit quarantine of invalid records."""

from __future__ import annotations

import pandas as pd


VALID_STATUSES = {"created", "approved", "invoiced", "processing", "shipped", "delivered", "canceled"}


def validate_orders(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Split incoming orders into (valid_df, quarantined_df_with_reason)."""
    out = df.copy()
    reasons = pd.Series("", index=out.index)

    def flag(mask: pd.Series, msg: str) -> None:
        nonlocal reasons
        reasons = reasons.where(~mask, reasons.str.cat(pd.Series(msg, index=out.index), sep="; ").str.lstrip("; "))

    flag(out["order_id"].isna() | (out["order_id"].astype(str).str.strip() == ""), "missing_order_id")
    flag(~out["order_status"].isin(VALID_STATUSES), "invalid_order_status")
    ts = pd.to_datetime(out["order_purchase_timestamp"], errors="coerce")
    flag(ts.isna(), "invalid_purchase_timestamp")
    rev = pd.to_numeric(out["review_score"], errors="coerce")
    flag(rev.isna() | (rev < 1) | (rev > 5), "invalid_review_score")

    bad_mask = reasons != ""
    valid = out.loc[~bad_mask].drop_duplicates(subset=["order_id"]).copy()
    quarantined = out.loc[bad_mask].copy()
    quarantined["rejection_reason"] = reasons.loc[bad_mask]
    return valid, quarantined


def validate_order_items(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Split incoming order_items into (valid_df, quarantined_df_with_reason)."""
    out = df.copy()
    reasons = pd.Series("", index=out.index)

    def flag(mask: pd.Series, msg: str) -> None:
        nonlocal reasons
        reasons = reasons.where(~mask, reasons.str.cat(pd.Series(msg, index=out.index), sep="; ").str.lstrip("; "))

    flag(out["order_id"].isna() | (out["order_id"].astype(str).str.strip() == ""), "missing_order_id")
    price = pd.to_numeric(out["price_brl"], errors="coerce")
    freight = pd.to_numeric(out["freight_brl"], errors="coerce")
    flag(price.isna() | (price <= 0), "non_positive_price")
    flag(freight.isna() | (freight < 0), "negative_freight")

    bad_mask = reasons != ""
    valid = out.loc[~bad_mask].drop_duplicates(subset=["order_id", "order_item_id"]).copy()
    quarantined = out.loc[bad_mask].copy()
    quarantined["rejection_reason"] = reasons.loc[bad_mask]
    return valid, quarantined
