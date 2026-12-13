"""Tests for DataFlow contracts, idempotent incremental loading, and mart exports."""

from dataflow.cli import run_demo
from dataflow.contracts import validate_orders
from dataflow.sources import generate_monthly_drop, write_drop
from dataflow.warehouse import load_monthly_drop


def test_contracts_quarantine_bad_rows():
    drop = generate_monthly_drop("2023-01", seed=42, n_orders=30, inject_bad_rows=5)
    valid, bad = validate_orders(drop["orders"])
    assert len(valid) == 30
    assert len(bad) == 5
    assert (bad["rejection_reason"].str.len() > 0).all()


def test_incremental_load_is_idempotent(tmp_path):
    db_path = tmp_path / "wh.db"
    drop1 = write_drop(generate_monthly_drop("2023-01", seed=42, n_orders=40), tmp_path / "2023-01")
    r1 = load_monthly_drop(db_path, drop1, "2023-01")
    r1_repeat = load_monthly_drop(db_path, drop1, "2023-01")
    assert r1["new_orders_inserted"] == 40
    assert r1_repeat["new_orders_inserted"] == 0
    assert r1_repeat["total_raw_orders"] == 40

    drop2 = write_drop(generate_monthly_drop("2023-02", seed=42, n_orders=35), tmp_path / "2023-02")
    r2 = load_monthly_drop(db_path, drop2, "2023-02")
    assert r2["new_orders_inserted"] == 35
    assert r2["total_raw_orders"] == 75


def test_demo_runs_three_months_and_exports_parquet(tmp_path):
    reports = run_demo(tmp_path, months=("2023-01", "2023-02", "2023-03"))
    assert len(reports) == 3
    assert reports[-1]["total_raw_orders"] == 540
    assert (tmp_path / "exports" / "olist_marts.parquet").exists()
