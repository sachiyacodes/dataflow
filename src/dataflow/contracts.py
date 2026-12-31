"""Schema validation contracts with explicit quarantine of invalid records."""

from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd


VALID_STATUSES = {"created", "approved", "invoiced", "processing", "shipped", "delivered", "canceled"}

REQUIRED_ORDER_COLS = [
    "order_id", "customer_id", "customer_state", "order_status",
    "order_purchase_timestamp", "order_delivered_customer_date",
    "order_estimated_delivery_date", "payment_type", "review_score",
]


class SchemaContractError(ValueError):
    """Raised when an incoming batch violates the expected column or type contract."""


def validate_orders_schema(df: pd.DataFrame) -> None:
    """Strict pre-load schema contract: rejects missing/renamed columns, unexpected extra columns, or bad types."""
    cols = set(df.columns)
    expected = set(REQUIRED_ORDER_COLS)
    missing = sorted(expected - cols)
    extra = sorted(cols - expected)
    if missing:
        raise SchemaContractError(f"Missing or renamed columns: {missing}")
    if extra:
        raise SchemaContractError(f"Unexpected extra columns: {extra}")
    # Type check: review_score must be parseable as numeric (reject pure string garbage)
    non_null = df["review_score"].dropna()
    if not non_null.empty and pd.to_numeric(non_null, errors="coerce").isna().any():
        raise SchemaContractError("Bad type in column 'review_score': non-numeric values found")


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
    has_rev = out["review_score"].notna() & (out["review_score"].astype(str).str.strip() != "")
    flag(has_rev & (rev.isna() | (rev < 1) | (rev > 5)), "invalid_review_score")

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


def _utc_timestamp(value: object) -> str | None:
    """Return an ISO 8601 timestamp in one fixed UTC format (so text order is time order), or None if invalid."""
    try:
        ts = datetime.fromisoformat(value)
        ts = ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)
    except (TypeError, ValueError, OverflowError):
        return None
    return ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def validate_status_events(events: list[dict]) -> tuple[list[dict], list[dict]]:
    """Split status events into (valid, quarantined with rejection_reason). Valid timestamps are normalised to UTC."""
    valid, quarantined = [], []
    for position, ev in enumerate(events, start=1):
        event_id = str(ev.get("event_id") or "").strip()
        order_id = str(ev.get("order_id") or "").strip()
        status = ev.get("new_status")
        event_ts = _utc_timestamp(ev.get("event_timestamp"))
        reasons = []
        if not event_id:
            reasons.append("missing_event_id")
        if not order_id:
            reasons.append("missing_order_id")
        if not isinstance(status, str) or status not in VALID_STATUSES:
            reasons.append("invalid_event_status")
        if event_ts is None:
            reasons.append("invalid_event_timestamp")
        if reasons:
            quarantined.append(
                {
                    "event_id": event_id or f"missing-id-{position}",
                    "order_id": order_id,
                    "new_status": str(status),
                    "event_timestamp": str(ev.get("event_timestamp")),
                    "rejection_reason": "; ".join(reasons),
                }
            )
        else:
            valid.append(
                {"event_id": event_id, "order_id": order_id, "new_status": status, "event_timestamp": event_ts}
            )
    return valid, quarantined
