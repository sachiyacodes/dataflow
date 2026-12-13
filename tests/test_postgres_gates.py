"""Gates 1-5 executed against live Postgres 16 via the shared warehouse loader (runs in CI when DATABASE_URL is set)."""

import os
import pytest

from dataflow.contracts import SchemaContractError
from dataflow.sources import generate_monthly_drop, write_drop
from dataflow.warehouse import load_monthly_drop_postgres


DATABASE_URL = os.environ.get("DATABASE_URL")
pytestmark = pytest.mark.skipif(not DATABASE_URL, reason="Requires DATABASE_URL pointing to Postgres 16")


def _pg_totals(url: str) -> tuple[int, float, int, int]:
    import psycopg

    with psycopg.connect(url) as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*), COALESCE(ROUND(SUM(price_brl), 2), 0) FROM raw.raw_order_items")
        r = cur.fetchone()
        cur.execute("SELECT COUNT(*) FROM raw.quarantine_orders")
        qo = int(cur.fetchone()[0])
        cur.execute("SELECT COUNT(*) FROM raw.quarantine_order_items")
        qi = int(cur.fetchone()[0])
        return int(r[0]), float(r[1]), qo, qi


def test_postgres_gates_1_to_5_and_mid_write_rollback(tmp_path):
    import psycopg

    # Clean slate for deterministic CI test
    with psycopg.connect(DATABASE_URL) as conn, conn.cursor() as cur:
        cur.execute("DROP SCHEMA IF EXISTS raw CASCADE;")

    drop1 = generate_monthly_drop("2023-01", seed=42, n_orders=60, inject_bad_rows=4)
    oid0 = drop1["orders"].loc[0, "order_id"]
    drop1["orders"].loc[0, "order_status"] = "shipped"
    drop1["orders"].loc[0, "review_score"] = 3
    # Real-world fixture 1: unreviewed order (NULL review_score) must load cleanly
    drop1["orders"].loc[1, "review_score"] = None
    # Real-world fixture 2: rejected order ('unavailable') with an item must quarantine its item
    drop1["orders"].loc[2, "order_status"] = "unavailable"
    drop1["status_events"] = []
    d1 = write_drop(drop1, tmp_path / "m1")

    # Gate 5 (raw reconciliation) + initial load
    r1 = load_monthly_drop_postgres(DATABASE_URL, d1, "2023-01")
    assert r1["orders_input"] == r1["orders_valid"] + r1["orders_quarantined"]
    before = _pg_totals(DATABASE_URL)

    # Gate 1: Rerun idempotency
    load_monthly_drop_postgres(DATABASE_URL, d1, "2023-01")
    assert _pg_totals(DATABASE_URL) == before

    # Gate 2: Mid-write crash rolls back cleanly, then resume matches clean state
    drop2 = generate_monthly_drop("2023-02", seed=42, n_orders=50, inject_bad_rows=3)
    d2 = write_drop(drop2, tmp_path / "m2")
    with pytest.raises(RuntimeError, match="Simulated mid-write crash"):
        load_monthly_drop_postgres(DATABASE_URL, d2, "2023-02", fail_mid_write=True)
    # Atomic rollback must leave Postgres identical to before m2
    assert _pg_totals(DATABASE_URL) == before
    # Resume m2 cleanly
    r2 = load_monthly_drop_postgres(DATABASE_URL, d2, "2023-02")
    assert r2["orders_input"] == r2["orders_valid"] + r2["orders_quarantined"]
    after_m2 = _pg_totals(DATABASE_URL)
    assert after_m2[0] == before[0] + 50

    # Gate 3: Late JSON status update & changed review_score update in place
    drop1["orders"].loc[0, "review_score"] = 5
    drop1["status_events"] = [{"event_id": "EVT-LATE-PG", "order_id": oid0, "new_status": "delivered", "event_timestamp": "2023-01-25T10:00:00Z"}]
    d1_upd = write_drop(drop1, tmp_path / "m1_upd")
    load_monthly_drop_postgres(DATABASE_URL, d1_upd, "2023-01")
    with psycopg.connect(DATABASE_URL) as conn, conn.cursor() as cur:
        cur.execute("SELECT order_status, review_score FROM raw.raw_orders WHERE order_id = %s", (oid0,))
        assert cur.fetchone() == ("delivered", 5)

    # Gate 4: Strict schema contract rejects renamed, extra, and bad-type without mutating Postgres
    for name, bad_df in [
        ("renamed", drop1["orders"].rename(columns={"order_id": "id"})),
        ("extra", drop1["orders"].assign(extra_col=1)),
        ("bad_type", drop1["orders"].assign(review_score="invalid")),
    ]:
        bad_dir = tmp_path / name
        bad_dir.mkdir()
        bad_df.to_csv(bad_dir / "orders.csv", index=False)
        for fn in ("order_items.csv", "fx_rates.csv", "status_events.json"):
            (bad_dir / fn).write_bytes((d1 / fn).read_bytes())
        with pytest.raises(SchemaContractError) as exc:
            load_monthly_drop_postgres(DATABASE_URL, bad_dir, "2023-03")
        print(f"ALERT [dataflow_pg_ci]: {exc.value}")
    assert _pg_totals(DATABASE_URL) == after_m2
