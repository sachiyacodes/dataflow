"""Replays, late status events, quarantine clean-up and dimension keys, on SQLite and (with DATABASE_URL) Postgres.

The Postgres cases drop the `raw` schema first, so DATABASE_URL must point to a throwaway database.
"""

import importlib.util
import os
from pathlib import Path
import sqlite3

import pytest

from dataflow.sources import generate_monthly_drop, write_drop
from dataflow.warehouse import load_monthly_drop, load_monthly_drop_postgres


DATABASE_URL = os.environ.get("DATABASE_URL")
SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


class SqliteWarehouse:
    def __init__(self, path):
        self.path = path

    def load(self, drop_dir, month):
        return load_monthly_drop(self.path, drop_dir, month)

    def rows(self, sql):
        with sqlite3.connect(self.path) as conn:
            return conn.execute(sql).fetchall()


class PostgresWarehouse:
    def __init__(self):
        import psycopg

        with psycopg.connect(DATABASE_URL) as conn:
            conn.execute("DROP SCHEMA IF EXISTS raw CASCADE")

    def load(self, drop_dir, month):
        return load_monthly_drop_postgres(DATABASE_URL, drop_dir, month)

    def rows(self, sql):
        import psycopg

        with psycopg.connect(DATABASE_URL, options="-c search_path=raw") as conn:
            return conn.execute(sql).fetchall()


@pytest.fixture(
    params=[
        "sqlite",
        pytest.param("postgres", marks=pytest.mark.skipif(not DATABASE_URL, reason="Requires DATABASE_URL")),
    ]
)
def warehouse(request, tmp_path):
    return SqliteWarehouse(tmp_path / "wh.db") if request.param == "sqlite" else PostgresWarehouse()


def _event(event_id, order_id, status, timestamp):
    return {"event_id": event_id, "order_id": order_id, "new_status": status, "event_timestamp": timestamp}


def _drop(month="2023-01", n_orders=5, events=()):
    drop = generate_monthly_drop(month, seed=7, n_orders=n_orders, inject_bad_rows=0)
    drop["status_events"] = list(events)
    return drop


def _status(warehouse, order_id):
    return warehouse.rows(f"SELECT order_status FROM raw_orders WHERE order_id = '{order_id}'")[0][0]


def _load_script(name):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_replaying_older_month_keeps_later_status_and_watermark(warehouse, tmp_path):
    jan = _drop("2023-01")
    oid = jan["orders"].loc[0, "order_id"]
    jan["orders"].loc[0, "order_status"] = "processing"
    jan["status_events"] = [_event("E1", oid, "shipped", "2023-01-20T10:00:00Z")]
    d1 = write_drop(jan, tmp_path / "jan")
    d2 = write_drop(_drop("2023-02", events=[_event("E2", oid, "delivered", "2023-02-03T10:00:00Z")]), tmp_path / "feb")

    warehouse.load(d1, "2023-01")
    assert _status(warehouse, oid) == "shipped"
    warehouse.load(d2, "2023-02")
    assert _status(warehouse, oid) == "delivered"

    warehouse.load(d1, "2023-01")
    assert _status(warehouse, oid) == "delivered"
    assert warehouse.rows("SELECT last_month FROM etl_watermarks") == [("2023-02",)]


def test_latest_status_is_chosen_by_event_time_not_file_order_or_text(warehouse, tmp_path):
    drop = _drop()
    oid = drop["orders"].loc[0, "order_id"]
    # 23:30 at UTC-3 is 02:30 UTC the next day, so E1 is the later event although its text sorts first.
    drop["status_events"] = [
        _event("E1", oid, "delivered", "2023-01-20T23:30:00-03:00"),
        _event("E2", oid, "shipped", "2023-01-21T01:00:00Z"),
    ]
    warehouse.load(write_drop(drop, tmp_path / "m"), "2023-01")
    assert _status(warehouse, oid) == "delivered"


def test_event_that_arrives_before_its_order_is_applied_later(warehouse, tmp_path):
    feb = _drop("2023-02")
    oid = feb["orders"].loc[0, "order_id"]
    jan = _drop("2023-01", events=[_event("E1", oid, "canceled", "2023-02-20T10:00:00Z")])
    warehouse.load(write_drop(jan, tmp_path / "jan"), "2023-01")
    warehouse.load(write_drop(feb, tmp_path / "feb"), "2023-02")
    assert _status(warehouse, oid) == "canceled"


def test_invalid_status_events_are_quarantined_then_cleared_when_corrected(warehouse, tmp_path):
    drop = _drop()
    oid = drop["orders"].loc[0, "order_id"]
    drop["status_events"] = [
        _event("E1", oid, "BANANA", "2023-01-20T10:00:00Z"),
        _event("E2", oid, "shipped", "not-a-date"),
        _event("", oid, "shipped", "2023-01-20T10:00:00Z"),
        _event("E4", None, "shipped", "2023-01-20T10:00:00Z"),
    ]
    d = write_drop(drop, tmp_path / "bad")
    report = warehouse.load(d, "2023-01")
    warehouse.load(d, "2023-01")
    assert report["status_events_quarantined"] == 4
    assert _status(warehouse, oid) == "delivered"
    assert sorted(r[0] for r in warehouse.rows("SELECT rejection_reason FROM quarantine_status_events")) == [
        "invalid_event_status", "invalid_event_timestamp", "missing_event_id", "missing_order_id",
    ]

    drop["status_events"] = [_event("E1", oid, "canceled", "2023-01-20T10:00:00Z")]
    warehouse.load(write_drop(drop, tmp_path / "fixed"), "2023-01")
    assert _status(warehouse, oid) == "canceled"
    assert warehouse.rows("SELECT event_id FROM quarantine_status_events WHERE event_id = 'E1'") == []


@pytest.mark.parametrize("corrected_month", ["2023-01", "2023-02"])
def test_corrected_order_and_items_leave_quarantine(warehouse, tmp_path, corrected_month):
    drop = _drop()
    drop["orders"].loc[0, "order_status"] = "unavailable"  # order 0 and, with it, its item
    drop["order_items"].loc[1, "price_brl"] = -1.0  # item of a good order
    bad_dir = write_drop(drop, tmp_path / "bad")
    warehouse.load(bad_dir, "2023-01")
    counts = "SELECT (SELECT COUNT(*) FROM {0}), (SELECT COUNT(*) FROM quarantine_{1})"
    assert warehouse.rows(counts.format("raw_orders", "orders")) == [(4, 1)]
    assert warehouse.rows(counts.format("raw_order_items", "order_items")) == [(3, 2)]

    drop["orders"].loc[0, "order_status"] = "delivered"
    drop["order_items"].loc[1, "price_brl"] = 10.0
    warehouse.load(write_drop(drop, tmp_path / "fixed"), corrected_month)
    assert warehouse.rows(counts.format("raw_orders", "orders")) == [(5, 0)]
    assert warehouse.rows(counts.format("raw_order_items", "order_items")) == [(5, 0)]

    # Replaying the old bad file must not count the loaded records a second time.
    warehouse.load(bad_dir, "2023-01")
    assert warehouse.rows(counts.format("raw_orders", "orders")) == [(5, 0)]
    assert warehouse.rows(counts.format("raw_order_items", "order_items")) == [(5, 0)]


def test_sqlite_dimensions_have_one_row_per_key_like_dbt(tmp_path):
    drop = _drop(n_orders=3)
    orders, items = drop["orders"], drop["order_items"]
    orders["customer_id"] = "C1"
    orders["customer_state"] = ["SP", "RJ", "MG"]
    orders["order_purchase_timestamp"] = ["2023-01-05 10:00:00", "2023-01-09 10:00:00", "2023-01-07 10:00:00"]
    items["seller_id"], items["seller_state"] = "S1", ["SP", "MG", "RJ"]
    items["product_id"], items["product_category"] = "P1", ["furniture", "beauty", "electronics"]
    wh = SqliteWarehouse(tmp_path / "wh.db")
    wh.load(write_drop(drop, tmp_path / "m"), "2023-01")
    assert wh.rows("SELECT * FROM dim_customer") == [("C1", "RJ")]  # state on the newest order
    assert wh.rows("SELECT * FROM dim_seller") == [("S1", "MG")]  # first state in sort order
    assert wh.rows("SELECT * FROM dim_product") == [("P1", "beauty")]  # first category in sort order


def test_six_gates_script_runs_and_reports_local_gates():
    gates = _load_script("run_six_gates").run_six_gates()["gates"]
    assert [g["pass"] for g in list(gates.values())[:5]] == [True] * 5
    assert "Missing or renamed columns" in gates["4_breaking_schema_and_alert"]["synthetic_failure_alert"]
    assert gates["6_postgres_dbt_ci"]["pass"] is None


@pytest.mark.skipif(not DATABASE_URL, reason="Requires DATABASE_URL")
def test_real_postgres_run_refuses_to_drop_existing_schemas_without_reset(tmp_path, monkeypatch):
    warehouse = PostgresWarehouse()
    warehouse.load(write_drop(_drop(), tmp_path / "m"), "2023-01")
    monkeypatch.chdir(tmp_path)
    with pytest.raises(SystemExit, match="--reset"):
        _load_script("run_real_olist_pg").main([])
    assert warehouse.rows("SELECT COUNT(*) FROM raw_orders") == [(5,)]


def test_dbt_is_found_next_to_the_running_python_or_on_path(tmp_path, monkeypatch):
    pytest.importorskip("psycopg")
    script = _load_script("run_real_olist_pg")
    name = "dbt.exe" if os.name == "nt" else "dbt"
    venv_bin, path_dir = tmp_path / "venv", tmp_path / "path"
    for folder in (venv_bin, path_dir):
        folder.mkdir()
        (folder / name).write_text("")
        (folder / name).chmod(0o755)
    monkeypatch.setattr(script.sys, "executable", str(venv_bin / "python"))
    monkeypatch.setenv("PATH", str(path_dir))
    assert Path(script._find_dbt()) == venv_bin / name
    (venv_bin / name).unlink()
    assert Path(script._find_dbt()) == path_dir / name
    (path_dir / name).unlink()
    with pytest.raises(SystemExit, match="dbt was not found"):
        script._find_dbt()
