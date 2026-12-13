"""Reliability, crash-recovery, schema-break, and exact money reconciliation tests for DataFlow."""

import sqlite3
import pandas as pd
import pytest

from dataflow.sources import generate_monthly_drop, write_drop
from dataflow.warehouse import load_monthly_drop


def test_crash_recovery_matches_uninterrupted_load(tmp_path):
    d1 = write_drop(generate_monthly_drop("2023-01", seed=11, n_orders=50), tmp_path / "m1")
    d2 = write_drop(generate_monthly_drop("2023-02", seed=11, n_orders=50), tmp_path / "m2")

    # Uninterrupted run
    db_clean = tmp_path / "clean.db"
    load_monthly_drop(db_clean, d1, "2023-01")
    load_monthly_drop(db_clean, d2, "2023-02")

    # Interrupted & restarted run (m1 loaded twice before m2)
    db_rec = tmp_path / "recovered.db"
    load_monthly_drop(db_rec, d1, "2023-01")
    load_monthly_drop(db_rec, d1, "2023-01")
    load_monthly_drop(db_rec, d2, "2023-02")

    with sqlite3.connect(db_clean) as c1, sqlite3.connect(db_rec) as c2:
        t1 = c1.execute("SELECT COUNT(*), ROUND(SUM(price_brl), 2) FROM fct_order_items").fetchone()
        t2 = c2.execute("SELECT COUNT(*), ROUND(SUM(price_brl), 2) FROM fct_order_items").fetchone()
    assert t1 == t2


def test_source_to_mart_reconciliation_and_breaking_schema(tmp_path):
    drop = generate_monthly_drop("2023-03", seed=99, n_orders=60, inject_bad_rows=4)
    d_dir = write_drop(drop, tmp_path / "m3")
    db = tmp_path / "recon.db"
    rep = load_monthly_drop(db, d_dir, "2023-03")
    assert rep["orders_valid"] == 60
    assert rep["orders_quarantined"] == 4

    # Exact money reconciliation within 0.01
    expected_brl = float(drop["order_items"].loc[drop["order_items"]["price_brl"] > 0, "price_brl"].head(60).sum())
    with sqlite3.connect(db) as conn:
        mart_count, mart_brl = conn.execute("SELECT COUNT(*), SUM(price_brl) FROM fct_order_items").fetchone()
    assert mart_count == 60
    assert abs(mart_brl - expected_brl) <= 0.01

    # Breaking schema (drop required column) fails loudly
    bad_dir = tmp_path / "bad_schema"
    bad_dir.mkdir()
    pd.DataFrame({"wrong_col": [1]}).to_csv(bad_dir / "orders.csv", index=False)
    (d_dir / "order_items.csv").replace(bad_dir / "order_items.csv")
    (d_dir / "fx_rates.csv").replace(bad_dir / "fx_rates.csv")
    (d_dir / "status_events.json").replace(bad_dir / "status_events.json")
    with pytest.raises(KeyError):
        load_monthly_drop(db, bad_dir, "2023-04")
