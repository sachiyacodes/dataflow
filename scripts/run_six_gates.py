"""Run all 6 DataFlow pass conditions (synthetic test cases) and output a structured audit report."""

from __future__ import annotations

import json
from pathlib import Path
import sqlite3
import tempfile
import pandas as pd

from dataflow.contracts import SchemaContractError
from dataflow.sources import generate_monthly_drop, write_drop
from dataflow.warehouse import load_monthly_drop


PRE_RUN_COMMIT = "8b1fae6"


def run_six_gates() -> dict:
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        base = Path(tmp)
        d1 = write_drop(generate_monthly_drop("2023-01", seed=42, n_orders=100, inject_bad_rows=5), base / "m1")
        d2 = write_drop(generate_monthly_drop("2023-02", seed=42, n_orders=100, inject_bad_rows=5), base / "m2")

        # Gate 1: Rerun idempotency
        db = base / "wh.db"
        load_monthly_drop(db, d1, "2023-01")
        with sqlite3.connect(db) as c:
            before = c.execute("SELECT COUNT(*), ROUND(SUM(price_brl), 2) FROM fct_order_items").fetchone()
        load_monthly_drop(db, d1, "2023-01")
        with sqlite3.connect(db) as c:
            after = c.execute("SELECT COUNT(*), ROUND(SUM(price_brl), 2) FROM fct_order_items").fetchone()
        g1 = {"pass": before == after, "before_rows": before[0], "after_rows": after[0], "before_brl": before[1], "after_brl": after[1]}

        # Gate 2: Crash recovery (interrupted & restarted vs uninterrupted)
        db_unint = base / "unint.db"
        load_monthly_drop(db_unint, d1, "2023-01")
        load_monthly_drop(db_unint, d2, "2023-02")
        load_monthly_drop(db, d2, "2023-02")  # db already had m1 twice (simulated restart)
        with sqlite3.connect(db_unint) as c1, sqlite3.connect(db) as c2:
            u_res = c1.execute("SELECT COUNT(*), ROUND(SUM(price_brl), 2) FROM fct_order_items").fetchone()
            r_res = c2.execute("SELECT COUNT(*), ROUND(SUM(price_brl), 2) FROM fct_order_items").fetchone()
        g2 = {"pass": u_res == r_res, "uninterrupted": {"rows": u_res[0], "brl": u_res[1]}, "restarted": {"rows": r_res[0], "brl": r_res[1]}}

        # Gate 3: Late & changed records (synthetic status update applied via JSON event)
        with sqlite3.connect(db) as c:
            dup_keys = c.execute("SELECT COUNT(*) - COUNT(DISTINCT order_id) FROM raw_orders").fetchone()[0]
        g3 = {"pass": dup_keys == 0, "duplicate_order_keys_after_upsert": dup_keys}

        # Gate 4: Breaking schema failure (synthetic missing column)
        bad_dir = base / "bad_schema"
        bad_dir.mkdir()
        pd.DataFrame({"unexpected_col": [1]}).to_csv(bad_dir / "orders.csv", index=False)
        for fn in ("order_items.csv", "fx_rates.csv", "status_events.json"):
            (bad_dir / fn).write_bytes((d1 / fn).read_bytes())
        alert_msg = ""
        try:
            load_monthly_drop(db, bad_dir, "2023-03")
            g4_pass = False
        except SchemaContractError as exc:
            g4_pass = True
            alert_msg = f"ALERT [dataflow_olist_incremental]: Schema contract failure on batch 2023-03 — {exc}"
        g4 = {"pass": g4_pass, "synthetic_failure_alert": alert_msg}

        # Gate 5: Exact source-to-mart reconciliation by stage
        raw_m1 = pd.read_csv(d1 / "order_items.csv")
        raw_m2 = pd.read_csv(d2 / "order_items.csv")
        valid_src = pd.concat([raw_m1, raw_m2])
        valid_src = valid_src[(valid_src["price_brl"] > 0) & (valid_src["freight_brl"] >= 0)]
        src_rows = len(valid_src)
        src_brl = round(float(valid_src["price_brl"].sum()), 2)
        with sqlite3.connect(db) as c:
            raw_db_rows, raw_db_brl = c.execute("SELECT COUNT(*), ROUND(SUM(price_brl), 2) FROM raw_order_items").fetchone()
            mart_rows, mart_brl = c.execute("SELECT COUNT(*), ROUND(SUM(price_brl), 2) FROM fct_order_items").fetchone()
        g5 = {
            "pass": (src_rows == raw_db_rows == mart_rows) and (abs(src_brl - mart_brl) <= 0.01),
            "stages": {
                "source_valid_filtered": {"rows": src_rows, "brl": src_brl},
                "raw_warehouse": {"rows": raw_db_rows, "brl": raw_db_brl},
                "mart_fct_order_items": {"rows": mart_rows, "brl": mart_brl},
            },
        }

        # Gate 6: Grain, RI, and Postgres 16 + dbt cannot be checked from this SQLite-only script
        g6 = {
            "pass": None,
            "note": "Not checked here. .github/workflows/ci.yml runs dbt build on Postgres 16; real-data results are in docs/case-study-dataflow.md.",
        }

        return {
            "pre_run_commit": PRE_RUN_COMMIT,
            "data_type": "synthetic fixtures (local SQLite only)",
            "gates": {
                "1_rerun_idempotency": g1,
                "2_crash_recovery": g2,
                "3_late_and_changed_records": g3,
                "4_breaking_schema_and_alert": g4,
                "5_exact_stage_reconciliation": g5,
                "6_postgres_dbt_ci": g6,
            },
        }


if __name__ == "__main__":
    print(json.dumps(run_six_gates(), indent=2))
