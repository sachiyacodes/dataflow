"""Post-dbt build reconciliation: verify marts.fct_order_items matches raw.raw_order_items on rows, money, and keys."""

from __future__ import annotations

import json
import os
import psycopg


def main() -> None:
    url = os.environ["DATABASE_URL"]
    with psycopg.connect(url) as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*), ROUND(SUM(price_brl), 2), ROUND(SUM(freight_brl), 2) FROM raw.raw_order_items")
        raw_rows, raw_price, raw_freight = cur.fetchone()

        cur.execute("SELECT COUNT(*), ROUND(SUM(price_brl), 2), ROUND(SUM(freight_brl), 2) FROM marts.fct_order_items")
        mart_rows, mart_price, mart_freight = cur.fetchone()

        cur.execute("""
            SELECT COUNT(*) FROM (
                SELECT order_id, order_item_id FROM raw.raw_order_items
                EXCEPT
                SELECT order_id, order_item_id FROM marts.fct_order_items
            ) missing
        """)
        missing_keys = int(cur.fetchone()[0])

        cur.execute("""
            SELECT COUNT(*) FROM (
                SELECT order_id, order_item_id FROM marts.fct_order_items
                GROUP BY order_id, order_item_id HAVING COUNT(*) > 1
            ) dups
        """)
        dup_keys = int(cur.fetchone()[0])

    report = {
        "raw_order_items": {"rows": int(raw_rows), "price_brl": float(raw_price), "freight_brl": float(raw_freight)},
        "mart_fct_order_items": {"rows": int(mart_rows), "price_brl": float(mart_price), "freight_brl": float(mart_freight)},
        "missing_keys_in_mart": missing_keys,
        "duplicate_keys_in_mart": dup_keys,
    }
    print(json.dumps(report, indent=2))

    assert raw_rows == mart_rows, f"Row mismatch: raw={raw_rows} vs mart={mart_rows}"
    assert abs(float(raw_price) - float(mart_price)) <= 0.01, f"Price mismatch: {raw_price} vs {mart_price}"
    assert abs(float(raw_freight) - float(mart_freight)) <= 0.01, f"Freight mismatch: {raw_freight} vs {mart_freight}"
    assert missing_keys == 0, f"Missing keys in mart: {missing_keys}"
    assert dup_keys == 0, f"Duplicate keys in mart: {dup_keys}"


if __name__ == "__main__":
    main()
