"""Full 25-month real Olist run on live Postgres 16 + dbt build + post-dbt reconciliation (Pass 1 & Pass 2).

The run needs empty `raw` and `marts` schemas. If either already exists in the DATABASE_URL database the script
stops without changing anything; pass --reset to permanently delete both schemas and start again.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import pandas as pd
import psycopg

from dataflow.olist_adapter import prepare_olist_monthly_drops
from dataflow.warehouse import load_monthly_drop_postgres


def _pg_snapshot(url: str) -> dict:
    with psycopg.connect(url) as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM raw.raw_orders")
        raw_o = int(cur.fetchone()[0])
        cur.execute("SELECT COUNT(*) FROM raw.quarantine_orders")
        q_o = int(cur.fetchone()[0])
        cur.execute("SELECT COUNT(*), COALESCE(ROUND(SUM(price_brl), 2), 0), COALESCE(ROUND(SUM(freight_brl), 2), 0) FROM raw.quarantine_order_items")
        q_i, q_p, q_f = cur.fetchone()
        cur.execute("SELECT COUNT(*), ROUND(SUM(price_brl), 2), ROUND(SUM(freight_brl), 2) FROM raw.raw_order_items")
        raw_i, raw_p, raw_f = cur.fetchone()
        cur.execute("SELECT COUNT(*), ROUND(SUM(price_brl), 2), ROUND(SUM(freight_brl), 2) FROM marts.fct_order_items")
        mart_i, mart_p, mart_f = cur.fetchone()
    return {
        "engine": "Postgres 16 + dbt build",
        "raw_orders": raw_o,
        "quarantine_orders": q_o,
        "quarantine_order_items": {"rows": int(q_i), "price_brl": float(q_p), "freight_brl": float(q_f)},
        "raw_order_items": {"rows": int(raw_i), "price_brl": float(raw_p), "freight_brl": float(raw_f)},
        "mart_fct_order_items": {"rows": int(mart_i), "price_brl": float(mart_p), "freight_brl": float(mart_f)},
    }


def _find_dbt() -> str:
    """Prefer the dbt installed beside the running Python (virtual environment not activated), then PATH."""
    found = shutil.which("dbt", path=str(Path(sys.executable).parent)) or shutil.which("dbt")
    if not found:
        raise SystemExit('dbt was not found. Install it with: pip install -e ".[postgres,dbt]"')
    return str(Path(found).resolve())


def _check_schemas(url: str, reset: bool) -> None:
    """Stop before anything is changed if the run would delete existing schemas and --reset was not given."""
    with psycopg.connect(url) as conn:
        existing = [r[0] for r in conn.execute("SELECT nspname FROM pg_namespace WHERE nspname IN ('raw', 'marts') ORDER BY 1")]
        target = f"database '{conn.info.dbname}' on {conn.info.host}:{conn.info.port}"
    if existing and not reset:
        raise SystemExit(
            f"Stopped: schema(s) {', '.join(existing)} already exist in {target}. "
            "Run again with --reset to permanently delete the raw and marts schemas and everything in them."
        )
    if existing:
        print(f"--reset: deleting schema(s) {', '.join(existing)} in {target}", file=sys.stderr)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--reset", action="store_true", help="permanently delete existing raw and marts schemas first")
    args = parser.parse_args(argv)
    url = os.environ["DATABASE_URL"]
    _check_schemas(url, args.reset)
    dbt_exe = _find_dbt()
    raw_dir = Path("data/raw")
    landing_dir = Path("data/landing_olist_real")

    csv_orders = pd.read_csv(raw_dir / "olist_orders_dataset.csv")
    csv_items = pd.read_csv(raw_dir / "olist_order_items_dataset.csv")
    csv_baseline = {
        "csv_orders_rows": len(csv_orders),
        "csv_items_rows": len(csv_items),
        "csv_items_price_brl": round(float(csv_items["price"].sum()), 2),
        "csv_items_freight_brl": round(float(csv_items["freight_value"].sum()), 2),
    }

    months = prepare_olist_monthly_drops(raw_dir, landing_dir)

    # Fresh Postgres schemas (_check_schemas has already stopped the run if this needed --reset)
    with psycopg.connect(url) as conn, conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS raw CASCADE; DROP SCHEMA IF EXISTS marts CASCADE;")

    # Pass 1: load all 25 months -> dbt build -> reconcile
    for m in months:
        load_monthly_drop_postgres(url, landing_dir / m, m)
    subprocess.run([dbt_exe, "build", "--profiles-dir", "."], cwd="dbt", check=True)
    snap1 = _pg_snapshot(url)

    # Pass 2 on SAME database (no reset) -> dbt build -> reconcile
    p2_batches = [load_monthly_drop_postgres(url, landing_dir / m, m) for m in months]
    subprocess.run([dbt_exe, "build", "--profiles-dir", "."], cwd="dbt", check=True)
    snap2 = _pg_snapshot(url)

    report = {
        "months_processed": len(months),
        "csv_baseline": csv_baseline,
        "pass_1_snapshot": snap1,
        "pass_2_snapshot": snap2,
        "pass_2_new_orders_inserted": sum(b["new_orders_inserted"] for b in p2_batches),
        "rerun_identical": (snap1 == snap2),
    }
    out = Path("data/warehouse/olist_real_postgres_report.json")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
