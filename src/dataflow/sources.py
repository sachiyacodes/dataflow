"""Multi-source generators/readers: Olist-shaped monthly CSV drops, JSON status events, and FX rates."""

from __future__ import annotations

import json
from pathlib import Path
import numpy as np
import pandas as pd


STATES = ["SP", "RJ", "MG", "RS", "PR", "SC", "BA", "DF", "GO", "PE"]
CATEGORIES = ["electronics", "home_decor", "furniture", "sports_leisure", "beauty", "watches_gifts"]
PAYMENTS = ["credit_card", "boleto", "voucher", "debit_card"]


def generate_monthly_drop(
    month: str,
    seed: int = 42,
    n_orders: int = 180,
    inject_bad_rows: int = 5,
) -> dict[str, pd.DataFrame | list[dict]]:
    """Generate a deterministic Olist-shaped monthly drop (CSV tables + JSON status events + FX)."""
    year, mon = map(int, month.split("-"))
    rng = np.random.default_rng(seed + year * 100 + mon)
    start = pd.Timestamp(year=year, month=mon, day=1)
    days_in_month = int((start + pd.offsets.MonthEnd(1)).day)

    orders_rows = []
    items_rows = []
    status_events = []

    for i in range(n_orders):
        oid = f"ORD-{year}{mon:02d}-{i+1:05d}"
        cid = f"CUST-{int(rng.integers(1, 600)):05d}"
        sid = f"SELL-{int(rng.integers(1, 45)):04d}"
        pid = f"PROD-{int(rng.integers(1, 120)):04d}"
        purchase_ts = start + pd.Timedelta(
            days=int(rng.integers(0, days_in_month)),
            hours=int(rng.integers(0, 24)),
            minutes=int(rng.integers(0, 60)),
        )
        est_days = int(rng.integers(7, 22))
        actual_days = max(2, est_days + int(rng.normal(-1.5, 4.0)))
        delivered_ts = purchase_ts + pd.Timedelta(days=actual_days)
        estimated_ts = purchase_ts + pd.Timedelta(days=est_days)

        price = round(float(rng.uniform(25.0, 450.0)), 2)
        freight = round(float(rng.uniform(10.0, 65.0)), 2)
        review = int(rng.choice([1, 2, 3, 4, 5], p=[0.18, 0.08, 0.12, 0.24, 0.38] if actual_days > est_days else [0.04, 0.04, 0.08, 0.28, 0.56]))

        orders_rows.append(
            {
                "order_id": oid,
                "customer_id": cid,
                "customer_state": str(rng.choice(STATES)),
                "order_status": "delivered",
                "order_purchase_timestamp": purchase_ts.strftime("%Y-%m-%d %H:%M:%S"),
                "order_delivered_customer_date": delivered_ts.strftime("%Y-%m-%d %H:%M:%S"),
                "order_estimated_delivery_date": estimated_ts.strftime("%Y-%m-%d %H:%M:%S"),
                "payment_type": str(rng.choice(PAYMENTS, p=[0.72, 0.18, 0.06, 0.04])),
                "review_score": review,
            }
        )
        items_rows.append(
            {
                "order_id": oid,
                "order_item_id": 1,
                "product_id": pid,
                "product_category": str(rng.choice(CATEGORIES)),
                "seller_id": sid,
                "seller_state": str(rng.choice(STATES[:5])),
                "price_brl": price,
                "freight_brl": freight,
            }
        )
        if i < 15:
            status_events.append(
                {
                    "event_id": f"EVT-{year}{mon:02d}-{i+1:04d}",
                    "order_id": oid,
                    "new_status": "delivered",
                    "event_timestamp": delivered_ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                }
            )

    # Inject controlled bad rows to prove quarantine contracts
    for b in range(inject_bad_rows):
        orders_rows.append(
            {
                "order_id": "" if b == 0 else f"BAD-{year}{mon:02d}-{b}",
                "customer_id": "CUST-99999",
                "customer_state": "XX",
                "order_status": "unknown_status",
                "order_purchase_timestamp": "not-a-date" if b == 1 else f"{month}-10 10:00:00",
                "order_delivered_customer_date": f"{month}-01 10:00:00",
                "order_estimated_delivery_date": f"{month}-15 10:00:00",
                "payment_type": "credit_card",
                "review_score": 9 if b == 2 else 4,
            }
        )
        items_rows.append(
            {
                "order_id": f"BAD-{year}{mon:02d}-{b}",
                "order_item_id": 1,
                "product_id": "PROD-0001",
                "product_category": "electronics",
                "seller_id": "SELL-0001",
                "seller_state": "SP",
                "price_brl": -15.0 if b % 2 == 0 else 50.0,
                "freight_brl": -2.0 if b % 2 == 1 else 10.0,
            }
        )

    fx_rate = round(float(5.0 + 0.15 * np.sin(mon)), 4)
    fx_df = pd.DataFrame(
        [
            {"rate_date": d.strftime("%Y-%m-%d"), "brl_per_usd": fx_rate}
            for d in pd.date_range(start, periods=days_in_month, freq="D")
        ]
    )

    return {
        "orders": pd.DataFrame(orders_rows),
        "order_items": pd.DataFrame(items_rows),
        "status_events": status_events,
        "fx_rates": fx_df,
    }


def write_drop(drop: dict, target_dir: Path) -> Path:
    target_dir.mkdir(parents=True, exist_ok=True)
    drop["orders"].to_csv(target_dir / "orders.csv", index=False)
    drop["order_items"].to_csv(target_dir / "order_items.csv", index=False)
    drop["fx_rates"].to_csv(target_dir / "fx_rates.csv", index=False)
    (target_dir / "status_events.json").write_text(
        json.dumps(drop["status_events"], indent=2), encoding="utf-8"
    )
    return target_dir
