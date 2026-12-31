"""Idempotent incremental watermark loader and star-schema mart builder (SQLite local / Postgres SQL)."""

from __future__ import annotations

import json
import logging
from pathlib import Path
import sqlite3
import pandas as pd

from dataflow.contracts import (
    validate_order_items,
    validate_orders,
    validate_orders_schema,
    validate_status_events,
)


logger = logging.getLogger(__name__)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS etl_watermarks (
    pipeline_name TEXT PRIMARY KEY,
    last_month TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_orders (
    order_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    customer_state TEXT NOT NULL,
    order_status TEXT NOT NULL,
    order_purchase_timestamp TEXT NOT NULL,
    order_delivered_customer_date TEXT,
    order_estimated_delivery_date TEXT,
    payment_type TEXT,
    review_score INTEGER
);

CREATE TABLE IF NOT EXISTS raw_order_items (
    order_id TEXT NOT NULL,
    order_item_id INTEGER NOT NULL,
    product_id TEXT NOT NULL,
    product_category TEXT NOT NULL,
    seller_id TEXT NOT NULL,
    seller_state TEXT NOT NULL,
    price_brl REAL NOT NULL,
    freight_brl REAL NOT NULL,
    PRIMARY KEY (order_id, order_item_id)
);

CREATE TABLE IF NOT EXISTS raw_fx_rates (
    rate_date TEXT PRIMARY KEY,
    brl_per_usd REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS quarantine_orders (
    batch_month TEXT NOT NULL,
    order_id TEXT NOT NULL,
    rejection_reason TEXT NOT NULL,
    PRIMARY KEY (batch_month, order_id)
);

CREATE TABLE IF NOT EXISTS quarantine_order_items (
    batch_month TEXT NOT NULL,
    order_id TEXT NOT NULL,
    order_item_id INTEGER NOT NULL,
    price_brl REAL,
    freight_brl REAL,
    rejection_reason TEXT NOT NULL,
    PRIMARY KEY (batch_month, order_id, order_item_id)
);

CREATE TABLE IF NOT EXISTS order_status_events (
    event_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    new_status TEXT NOT NULL,
    event_timestamp TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_order_status_events_order ON order_status_events (order_id, event_timestamp);

CREATE TABLE IF NOT EXISTS quarantine_status_events (
    batch_month TEXT NOT NULL,
    event_id TEXT NOT NULL,
    order_id TEXT NOT NULL,
    new_status TEXT NOT NULL,
    event_timestamp TEXT NOT NULL,
    rejection_reason TEXT NOT NULL,
    PRIMARY KEY (batch_month, event_id)
);
"""

# After each load, a key is either in a raw table or in quarantine, never in both.
CLEAR_RESOLVED_SQL = (
    "DELETE FROM {schema}quarantine_orders WHERE order_id IN (SELECT order_id FROM {schema}raw_orders)",
    """DELETE FROM {schema}quarantine_order_items WHERE EXISTS (
           SELECT 1 FROM {schema}raw_order_items i
           WHERE i.order_id = {schema}quarantine_order_items.order_id
             AND i.order_item_id = {schema}quarantine_order_items.order_item_id)""",
    "DELETE FROM {schema}quarantine_status_events WHERE event_id IN (SELECT event_id FROM {schema}order_status_events)",
)

# Uses every stored event, so replaying an old month cannot undo a newer status. Equal times: highest event_id wins.
APPLY_LATEST_STATUS_SQL = """
UPDATE {schema}raw_orders SET order_status = (
    SELECT e.new_status FROM {schema}order_status_events e
    WHERE e.order_id = {schema}raw_orders.order_id
    ORDER BY e.event_timestamp DESC, e.event_id DESC LIMIT 1
)
WHERE order_id IN (SELECT order_id FROM {schema}order_status_events)
"""

# The dimensions follow the DISTINCT ON models in dbt/models/marts: one row per key.
MARTS_SQL = """
DROP TABLE IF EXISTS dim_customer;
CREATE TABLE dim_customer AS
SELECT customer_id, customer_state FROM (
    SELECT customer_id, customer_state,
           ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_purchase_timestamp DESC) AS rn
    FROM raw_orders
) WHERE rn = 1;

DROP TABLE IF EXISTS dim_seller;
CREATE TABLE dim_seller AS
SELECT seller_id, seller_state FROM (
    SELECT seller_id, seller_state,
           ROW_NUMBER() OVER (PARTITION BY seller_id ORDER BY seller_state) AS rn
    FROM raw_order_items
) WHERE rn = 1;

DROP TABLE IF EXISTS dim_product;
CREATE TABLE dim_product AS
SELECT product_id, product_category FROM (
    SELECT product_id, product_category,
           ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY product_category) AS rn
    FROM raw_order_items
) WHERE rn = 1;

DROP TABLE IF EXISTS fct_order_items;
CREATE TABLE fct_order_items AS
SELECT
    i.order_id,
    i.order_item_id,
    o.customer_id,
    o.customer_state,
    i.seller_id,
    i.seller_state,
    i.product_id,
    i.product_category,
    substr(o.order_purchase_timestamp, 1, 10) AS order_date,
    o.order_status,
    o.payment_type,
    o.review_score,
    i.price_brl,
    i.freight_brl,
    ROUND(i.price_brl / COALESCE(fx.brl_per_usd, 5.0), 2) AS price_usd,
    ROUND((julianday(o.order_delivered_customer_date) - julianday(o.order_purchase_timestamp)), 2) AS delivery_days,
    CASE WHEN julianday(o.order_delivered_customer_date) > julianday(o.order_estimated_delivery_date) THEN 1 ELSE 0 END AS is_late
FROM raw_order_items i
INNER JOIN raw_orders o ON i.order_id = o.order_id
LEFT JOIN raw_fx_rates fx ON substr(o.order_purchase_timestamp, 1, 10) = fx.rate_date;
"""


def _warn_rejected_updates(orders_bad: pd.DataFrame, items_bad: pd.DataFrame, loaded_orders: set, loaded_items: set) -> None:
    """Log rejected rows whose key is already loaded: the loaded version stays and no quarantine row is kept."""
    for r in orders_bad.itertuples(index=False):
        if str(r.order_id) in loaded_orders:
            logger.warning("Order %s: rejected update (%s); loaded version kept", r.order_id, r.rejection_reason)
    for r in items_bad.itertuples(index=False):
        if (str(r.order_id), int(r.order_item_id)) in loaded_items:
            logger.warning(
                "Item %s/%s: rejected update (%s); loaded version kept", r.order_id, r.order_item_id, r.rejection_reason
            )


def init_warehouse(db_path: Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(db_path) as conn:
        conn.executescript(SCHEMA_SQL)


def load_monthly_drop(db_path: Path, drop_dir: Path, month: str) -> dict:
    """Validate, quarantine, idempotently upsert a monthly drop, apply JSON status updates, and rebuild marts."""
    init_warehouse(db_path)
    orders_raw = pd.read_csv(drop_dir / "orders.csv")
    validate_orders_schema(orders_raw)
    items_raw = pd.read_csv(drop_dir / "order_items.csv")
    fx_raw = pd.read_csv(drop_dir / "fx_rates.csv")
    status_events = json.loads((drop_dir / "status_events.json").read_text(encoding="utf-8"))

    orders_ok, orders_bad = validate_orders(orders_raw)
    items_ok_raw, items_bad = validate_order_items(items_raw)
    valid_order_ids = set(orders_ok["order_id"].astype(str))
    orphan_mask = ~items_ok_raw["order_id"].astype(str).isin(valid_order_ids)
    items_orphan = items_ok_raw.loc[orphan_mask].copy()
    items_orphan["rejection_reason"] = "parent_order_quarantined"
    items_ok = items_ok_raw.loc[~orphan_mask].copy()
    items_bad_all = pd.concat([items_bad, items_orphan], ignore_index=True)
    events_ok, events_bad = validate_status_events(status_events)

    with sqlite3.connect(db_path) as conn:
        before_orders = conn.execute("SELECT COUNT(*) FROM raw_orders").fetchone()[0]

        conn.executemany(
            """INSERT INTO raw_orders VALUES (?,?,?,?,?,?,?,?,?)
               ON CONFLICT(order_id) DO UPDATE SET
                 order_status=excluded.order_status,
                 order_delivered_customer_date=excluded.order_delivered_customer_date,
                 review_score=excluded.review_score""",
            [
                (
                    r.order_id, r.customer_id, r.customer_state, r.order_status,
                    r.order_purchase_timestamp, r.order_delivered_customer_date,
                    r.order_estimated_delivery_date, r.payment_type,
                    None if pd.isna(r.review_score) else int(r.review_score),
                )
                for r in orders_ok.itertuples(index=False)
            ],
        )
        conn.executemany(
            """INSERT INTO raw_order_items VALUES (?,?,?,?,?,?,?,?)
               ON CONFLICT(order_id, order_item_id) DO UPDATE SET
                 price_brl=excluded.price_brl, freight_brl=excluded.freight_brl""",
            items_ok[
                [
                    "order_id", "order_item_id", "product_id", "product_category",
                    "seller_id", "seller_state", "price_brl", "freight_brl",
                ]
            ].itertuples(index=False, name=None),
        )
        conn.executemany(
            """INSERT INTO raw_fx_rates VALUES (?,?)
               ON CONFLICT(rate_date) DO UPDATE SET brl_per_usd=excluded.brl_per_usd""",
            fx_raw[["rate_date", "brl_per_usd"]].itertuples(index=False, name=None),
        )
        if not orders_bad.empty:
            conn.executemany(
                "INSERT INTO quarantine_orders VALUES (?,?,?) ON CONFLICT(batch_month, order_id) DO NOTHING",
                [(month, str(r.order_id), str(r.rejection_reason)) for r in orders_bad.itertuples(index=False)],
            )
        if not items_bad_all.empty:
            conn.executemany(
                "INSERT INTO quarantine_order_items VALUES (?,?,?,?,?,?) ON CONFLICT(batch_month, order_id, order_item_id) DO NOTHING",
                [
                    (month, str(r.order_id), int(r.order_item_id), float(r.price_brl), float(r.freight_brl), str(r.rejection_reason))
                    for r in items_bad_all.itertuples(index=False)
                ],
            )
        conn.executemany(
            """INSERT INTO order_status_events VALUES (:event_id, :order_id, :new_status, :event_timestamp)
               ON CONFLICT(event_id) DO NOTHING""",
            events_ok,
        )
        conn.executemany(
            """INSERT INTO quarantine_status_events
               VALUES (:batch_month, :event_id, :order_id, :new_status, :event_timestamp, :rejection_reason)
               ON CONFLICT(batch_month, event_id) DO NOTHING""",
            [{"batch_month": month, **ev} for ev in events_bad],
        )
        _warn_rejected_updates(
            orders_bad,
            items_bad_all,
            {row[0] for row in conn.execute("SELECT order_id FROM quarantine_orders INTERSECT SELECT order_id FROM raw_orders")},
            set(
                conn.execute(
                    """SELECT order_id, order_item_id FROM quarantine_order_items
                       INTERSECT SELECT order_id, order_item_id FROM raw_order_items"""
                )
            ),
        )
        for statement in (*CLEAR_RESOLVED_SQL, APPLY_LATEST_STATUS_SQL):
            conn.execute(statement.format(schema=""))
        conn.execute(
            """INSERT INTO etl_watermarks VALUES ('olist_pipeline', ?, datetime('now'))
               ON CONFLICT(pipeline_name) DO UPDATE SET
                 last_month=MAX(etl_watermarks.last_month, excluded.last_month), updated_at=excluded.updated_at""",
            (month,),
        )
        conn.executescript(MARTS_SQL)
        after_orders = conn.execute("SELECT COUNT(*) FROM raw_orders").fetchone()[0]
        mart_rows = conn.execute("SELECT COUNT(*) FROM fct_order_items").fetchone()[0]

    return {
        "month": month,
        "orders_input": len(orders_raw),
        "orders_valid": len(orders_ok),
        "orders_quarantined": len(orders_bad),
        "items_quarantined": len(items_bad_all),
        "status_events_quarantined": len(events_bad),
        "new_orders_inserted": after_orders - before_orders,
        "total_raw_orders": after_orders,
        "fct_order_items_rows": mart_rows,
    }


PG_SCHEMA_SQL = """
CREATE SCHEMA IF NOT EXISTS raw;
CREATE TABLE IF NOT EXISTS raw.etl_watermarks (
    pipeline_name TEXT PRIMARY KEY,
    last_month TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS raw.raw_orders (
    order_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    customer_state TEXT NOT NULL,
    order_status TEXT NOT NULL,
    order_purchase_timestamp TIMESTAMP NOT NULL,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP,
    payment_type TEXT,
    review_score INTEGER
);
CREATE TABLE IF NOT EXISTS raw.raw_order_items (
    order_id TEXT NOT NULL,
    order_item_id INTEGER NOT NULL,
    product_id TEXT NOT NULL,
    product_category TEXT NOT NULL,
    seller_id TEXT NOT NULL,
    seller_state TEXT NOT NULL,
    price_brl NUMERIC(14,2) NOT NULL,
    freight_brl NUMERIC(14,2) NOT NULL,
    PRIMARY KEY (order_id, order_item_id)
);
CREATE TABLE IF NOT EXISTS raw.raw_fx_rates (
    rate_date DATE PRIMARY KEY,
    brl_per_usd NUMERIC(10,4) NOT NULL
);
CREATE TABLE IF NOT EXISTS raw.quarantine_orders (
    batch_month TEXT NOT NULL,
    order_id TEXT NOT NULL,
    rejection_reason TEXT NOT NULL,
    PRIMARY KEY (batch_month, order_id)
);
CREATE TABLE IF NOT EXISTS raw.quarantine_order_items (
    batch_month TEXT NOT NULL,
    order_id TEXT NOT NULL,
    order_item_id INTEGER NOT NULL,
    price_brl NUMERIC(14,2),
    freight_brl NUMERIC(14,2),
    rejection_reason TEXT NOT NULL,
    PRIMARY KEY (batch_month, order_id, order_item_id)
);
CREATE TABLE IF NOT EXISTS raw.order_status_events (
    event_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    new_status TEXT NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_order_status_events_order ON raw.order_status_events (order_id, event_timestamp);
CREATE TABLE IF NOT EXISTS raw.quarantine_status_events (
    batch_month TEXT NOT NULL,
    event_id TEXT NOT NULL,
    order_id TEXT NOT NULL,
    new_status TEXT NOT NULL,
    event_timestamp TEXT NOT NULL,
    rejection_reason TEXT NOT NULL,
    PRIMARY KEY (batch_month, event_id)
);
"""


def load_monthly_drop_postgres(
    database_url: str,
    drop_dir: Path,
    month: str,
    fail_mid_write: bool = False,
) -> dict:
    """Shared validation/quarantine/upsert loader targeting Postgres 16 inside one atomic transaction."""
    import psycopg

    orders_raw = pd.read_csv(drop_dir / "orders.csv")
    validate_orders_schema(orders_raw)
    items_raw = pd.read_csv(drop_dir / "order_items.csv")
    fx_raw = pd.read_csv(drop_dir / "fx_rates.csv")
    status_events = json.loads((drop_dir / "status_events.json").read_text(encoding="utf-8"))

    orders_ok, orders_bad = validate_orders(orders_raw)
    items_ok_raw, items_bad = validate_order_items(items_raw)
    valid_order_ids = set(orders_ok["order_id"].astype(str))
    orphan_mask = ~items_ok_raw["order_id"].astype(str).isin(valid_order_ids)
    items_orphan = items_ok_raw.loc[orphan_mask].copy()
    items_orphan["rejection_reason"] = "parent_order_quarantined"
    items_ok = items_ok_raw.loc[~orphan_mask].copy()
    items_bad_all = pd.concat([items_bad, items_orphan], ignore_index=True)
    events_ok, events_bad = validate_status_events(status_events)

    with psycopg.connect(database_url) as conn:
        with conn.cursor() as cur:
            cur.execute(PG_SCHEMA_SQL)
            cur.execute("SELECT COUNT(*) FROM raw.raw_orders")
            before_orders = int(cur.fetchone()[0])

            cur.executemany(
                """INSERT INTO raw.raw_orders VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                   ON CONFLICT (order_id) DO UPDATE SET
                     order_status = EXCLUDED.order_status,
                     order_delivered_customer_date = EXCLUDED.order_delivered_customer_date,
                     review_score = EXCLUDED.review_score""",
                [
                    (
                        r.order_id, r.customer_id, r.customer_state, r.order_status,
                        r.order_purchase_timestamp,
                        None if pd.isna(r.order_delivered_customer_date) else r.order_delivered_customer_date,
                        None if pd.isna(r.order_estimated_delivery_date) else r.order_estimated_delivery_date,
                        None if pd.isna(r.payment_type) else r.payment_type,
                        None if pd.isna(r.review_score) else int(r.review_score),
                    )
                    for r in orders_ok.itertuples(index=False)
                ],
            )
            if fail_mid_write:
                raise RuntimeError("Simulated mid-write crash after raw_orders upsert (transaction must roll back)")

            cur.executemany(
                """INSERT INTO raw.raw_order_items VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                   ON CONFLICT (order_id, order_item_id) DO UPDATE SET
                     price_brl = EXCLUDED.price_brl, freight_brl = EXCLUDED.freight_brl""",
                list(
                    items_ok[
                        [
                            "order_id", "order_item_id", "product_id", "product_category",
                            "seller_id", "seller_state", "price_brl", "freight_brl",
                        ]
                    ].itertuples(index=False, name=None)
                ),
            )
            cur.executemany(
                """INSERT INTO raw.raw_fx_rates VALUES (%s,%s)
                   ON CONFLICT (rate_date) DO UPDATE SET brl_per_usd = EXCLUDED.brl_per_usd""",
                list(fx_raw[["rate_date", "brl_per_usd"]].itertuples(index=False, name=None)),
            )
            if not orders_bad.empty:
                cur.executemany(
                    "INSERT INTO raw.quarantine_orders VALUES (%s,%s,%s) ON CONFLICT (batch_month, order_id) DO NOTHING",
                    [(month, str(r.order_id), str(r.rejection_reason)) for r in orders_bad.itertuples(index=False)],
                )
            if not items_bad_all.empty:
                cur.executemany(
                    "INSERT INTO raw.quarantine_order_items VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (batch_month, order_id, order_item_id) DO NOTHING",
                    [
                        (month, str(r.order_id), int(r.order_item_id), float(r.price_brl), float(r.freight_brl), str(r.rejection_reason))
                        for r in items_bad_all.itertuples(index=False)
                    ],
                )
            cur.executemany(
                """INSERT INTO raw.order_status_events
                   VALUES (%(event_id)s, %(order_id)s, %(new_status)s, %(event_timestamp)s)
                   ON CONFLICT (event_id) DO NOTHING""",
                events_ok,
            )
            cur.executemany(
                """INSERT INTO raw.quarantine_status_events
                   VALUES (%(batch_month)s, %(event_id)s, %(order_id)s, %(new_status)s, %(event_timestamp)s, %(rejection_reason)s)
                   ON CONFLICT (batch_month, event_id) DO NOTHING""",
                [{"batch_month": month, **ev} for ev in events_bad],
            )
            cur.execute("SELECT order_id FROM raw.quarantine_orders INTERSECT SELECT order_id FROM raw.raw_orders")
            loaded_orders = {row[0] for row in cur.fetchall()}
            cur.execute(
                """SELECT order_id, order_item_id FROM raw.quarantine_order_items
                   INTERSECT SELECT order_id, order_item_id FROM raw.raw_order_items"""
            )
            _warn_rejected_updates(orders_bad, items_bad_all, loaded_orders, set(cur.fetchall()))
            for statement in (*CLEAR_RESOLVED_SQL, APPLY_LATEST_STATUS_SQL):
                cur.execute(statement.format(schema="raw."))
            cur.execute(
                """INSERT INTO raw.etl_watermarks (pipeline_name, last_month, updated_at)
                   VALUES ('olist_pipeline', %s, NOW())
                   ON CONFLICT (pipeline_name) DO UPDATE SET
                     last_month = GREATEST(raw.etl_watermarks.last_month, EXCLUDED.last_month), updated_at = NOW()""",
                (month,),
            )
            cur.execute("SELECT COUNT(*) FROM raw.raw_orders")
            after_orders = int(cur.fetchone()[0])

    return {
        "month": month,
        "orders_input": len(orders_raw),
        "orders_valid": len(orders_ok),
        "orders_quarantined": len(orders_bad),
        "items_quarantined": len(items_bad_all),
        "status_events_quarantined": len(events_bad),
        "new_orders_inserted": after_orders - before_orders,
        "total_raw_orders": after_orders,
    }


def export_marts(db_path: Path, export_dir: Path) -> Path:
    """Export fct_order_items to Parquet for downstream OptiChain consumption."""
    export_dir.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(db_path) as conn:
        df = pd.read_sql_query("SELECT * FROM fct_order_items", conn)
    out = export_dir / "olist_marts.parquet"
    df.to_parquet(out, index=False)
    df.to_csv(export_dir / "olist_marts.csv", index=False)
    return out
