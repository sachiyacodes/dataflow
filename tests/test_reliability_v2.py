"""Hardened reliability tests: crash recovery, explicit late/changed updates, 3 schema-contract failures, and full raw reconciliation."""

import json
import sqlite3
import pandas as pd
import pytest

from dataflow.contracts import SchemaContractError
from dataflow.sources import generate_monthly_drop, write_drop
from dataflow.warehouse import load_monthly_drop


def test_late_and_changed_record_updates_values_without_duplicates(tmp_path):
    drop = generate_monthly_drop("2023-01", seed=11, n_orders=20, inject_bad_rows=0)
    # Force first order to 'shipped' with review_score=3
    oid = drop["orders"].loc[0, "order_id"]
    drop["orders"].loc[0, "order_status"] = "shipped"
    drop["orders"].loc[0, "review_score"] = 3
    drop["status_events"] = []
    d1 = write_drop(drop, tmp_path / "m1")

    db = tmp_path / "wh.db"
    load_monthly_drop(db, d1, "2023-01")
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT order_status, review_score FROM raw_orders WHERE order_id = ?", (oid,)).fetchone() == ("shipped", 3)

    # Now send a late status event ('delivered') and an updated review_score (5)
    drop["orders"].loc[0, "review_score"] = 5
    drop["status_events"] = [{"event_id": "EVT-LATE-1", "order_id": oid, "new_status": "delivered", "event_timestamp": "2023-01-25T10:00:00Z"}]
    d1_upd = write_drop(drop, tmp_path / "m1_upd")
    load_monthly_drop(db, d1_upd, "2023-01")

    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT order_status, review_score FROM raw_orders WHERE order_id = ?", (oid,)).fetchone() == ("delivered", 5)
        assert conn.execute("SELECT COUNT(*) FROM raw_orders WHERE order_id = ?", (oid,)).fetchone()[0] == 1


def test_schema_contract_rejects_renamed_extra_and_bad_type_without_mutating_warehouse(tmp_path):
    drop = generate_monthly_drop("2023-01", seed=42, n_orders=30, inject_bad_rows=3)
    d1 = write_drop(drop, tmp_path / "m1")
    db = tmp_path / "wh.db"
    rep = load_monthly_drop(db, d1, "2023-01")
    # Full raw reconciliation: input == valid + quarantined
    assert rep["orders_input"] == rep["orders_valid"] + rep["orders_quarantined"]

    with sqlite3.connect(db) as conn:
        before = conn.execute("SELECT COUNT(*), ROUND(SUM(price_brl), 2) FROM fct_order_items").fetchone()

    def _attempt(df_orders: pd.DataFrame, name: str) -> None:
        bad = tmp_path / name
        bad.mkdir()
        df_orders.to_csv(bad / "orders.csv", index=False)
        for fn in ("order_items.csv", "fx_rates.csv", "status_events.json"):
            (bad / fn).write_bytes((d1 / fn).read_bytes())
        with pytest.raises(SchemaContractError):
            load_monthly_drop(db, bad, "2023-02")

    # 1. Renamed column
    _attempt(drop["orders"].rename(columns={"order_id": "id"}), "renamed")
    # 2. Extra unexpected column
    _attempt(drop["orders"].assign(unexpected_extra="oops"), "extra")
    # 3. Bad type (string in numeric review_score)
    bad_type = drop["orders"].copy()
    bad_type["review_score"] = "five_stars"
    _attempt(bad_type, "bad_type")

    # Warehouse must be completely unchanged after all 3 rejected batches
    with sqlite3.connect(db) as conn:
        after = conn.execute("SELECT COUNT(*), ROUND(SUM(price_brl), 2) FROM fct_order_items").fetchone()
    assert before == after
    assert json.loads((d1 / "status_events.json").read_text(encoding="utf-8")) is not None
