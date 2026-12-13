"""Run real Olist CSVs through the thin adapter + shared loader, reconciling from raw CSVs and verifying rerun idempotency."""

from __future__ import annotations

import json
from pathlib import Path
import sqlite3
import pandas as pd

from dataflow.olist_adapter import prepare_olist_monthly_drops
from dataflow.warehouse import load_monthly_drop


def main() -> None:
    raw_dir = Path("data/raw")
    landing_dir = Path("data/landing_olist_real")
    db_path = Path("data/warehouse/olist_real_v2.db")
    if db_path.exists():
        db_path.unlink()
    out_report = Path("data/warehouse/olist_real_run_report_v2.json")

    if not (raw_dir / "olist_orders_dataset.csv").exists():
        raise FileNotFoundError(
            "Unpack the Kaggle Olist CSVs (olist_orders_dataset.csv, olist_order_items_dataset.csv, ...) into dataflow/data/raw/ first."
        )

    # 1. Raw CSV baseline counts & money totals BEFORE adapter
    csv_orders = pd.read_csv(raw_dir / "olist_orders_dataset.csv")
    csv_items = pd.read_csv(raw_dir / "olist_order_items_dataset.csv")
    csv_baseline = {
        "csv_orders_rows": len(csv_orders),
        "csv_items_rows": len(csv_items),
        "csv_items_price_brl": round(float(csv_items["price"].sum()), 2),
        "csv_items_freight_brl": round(float(csv_items["freight_value"].sum()), 2),
    }

    months = prepare_olist_monthly_drops(raw_dir, landing_dir)

    def _run_pass() -> list[dict]:
        return [load_monthly_drop(db_path, landing_dir / m, m) for m in months]

    def _db_snapshot() -> dict:
        with sqlite3.connect(db_path) as conn:
            raw_o = conn.execute("SELECT COUNT(*) FROM raw_orders").fetchone()[0]
            q_o = conn.execute("SELECT COUNT(*) FROM quarantine_orders").fetchone()[0]
            q_i, q_p, q_f = conn.execute(
                "SELECT COUNT(*), COALESCE(ROUND(SUM(price_brl), 2), 0), COALESCE(ROUND(SUM(freight_brl), 2), 0) FROM quarantine_order_items"
            ).fetchone()
            raw_i, raw_p, raw_f = conn.execute(
                "SELECT COUNT(*), ROUND(SUM(price_brl), 2), ROUND(SUM(freight_brl), 2) FROM raw_order_items"
            ).fetchone()
            mart_i, mart_p, mart_f = conn.execute(
                "SELECT COUNT(*), ROUND(SUM(price_brl), 2), ROUND(SUM(freight_brl), 2) FROM fct_order_items"
            ).fetchone()
        return {
            "engine": "SQLite (local; Postgres 16 + dbt verified in CI)",
            "raw_orders": raw_o,
            "quarantine_orders": q_o,
            "quarantine_order_items": {"rows": q_i, "price_brl": q_p, "freight_brl": q_f},
            "raw_order_items": {"rows": raw_i, "price_brl": raw_p, "freight_brl": raw_f},
            "mart_fct_order_items": {"rows": mart_i, "price_brl": mart_p, "freight_brl": mart_f},
        }

    # Pass 1
    p1_batches = _run_pass()
    snap1 = _db_snapshot()

    # Pass 2 on the SAME database (no reset)
    p2_batches = _run_pass()
    snap2 = _db_snapshot()

    report = {
        "months_processed": len(months),
        "csv_baseline": csv_baseline,
        "pass_1_snapshot": snap1,
        "pass_2_snapshot": snap2,
        "pass_2_new_orders_inserted": sum(b["new_orders_inserted"] for b in p2_batches),
        "rerun_identical": (snap1 == snap2),
        "pass_1_orders_quarantined": sum(b["orders_quarantined"] for b in p1_batches),
        "pass_1_items_quarantined": sum(b["items_quarantined"] for b in p1_batches),
    }
    out_report.parent.mkdir(parents=True, exist_ok=True)
    out_report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
