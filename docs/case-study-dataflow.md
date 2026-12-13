# DataFlow — End-to-End E-Commerce ELT Case Study

> **Headline:** *Real data exposed bugs that my synthetic tests missed.*  
> **Status: Complete & verified on a local Docker Postgres 16 container + `dbt build` (4 star-schema models + 17 data tests including referential integrity) across all 25 months of real Olist data.**

## 1. Traceability & Scope
- **Pre-run pass-conditions commit:** `1c4f817` (`docs/pass-conditions.md`).
- **Rule-change commit:** `08b05a9` (null `review_score` allowed, `quarantine_order_items` added, composite quarantine PKs).
- **Postgres `NaN → TIMESTAMP` + grain fix commit:** `e26ff90`.
- **Dimensions + `relationships` RI tests commit:** `23b3dbf`.
- **Models built (`dbt`):** `dim_customer` (`98,832` — **order-scoped `customer_id` grain**, 1 per loaded order; in Olist `customer_unique_id` identifies distinct persons, not `customer_id`), `dim_product` (`32,945`), `dim_seller` (`3,092`), `fct_order_items` (`112,643`). *(Note: staging layer is omitted as a recorded scope simplification; `marts` read directly from validated `raw.*` tables.)*

## 2. Pass-Condition Verification Table

| # | Pass Condition | Environment / Data | Result |
|---:|---|---|---|
| 1 | Rerun idempotency (incl. quarantine counts) | Real Olist (Postgres 16) + Synthetic CI (Postgres 16) | **PASS** (`0` new rows; `rerun_identical: true`) |
| 2 | Mid-write crash recovery (atomic rollback + resume) | **Synthetic** (Postgres 16 CI) | **PASS** |
| 3 | Late JSON status & changed `review_score` upserts | **Synthetic** (Postgres 16 CI) | **PASS** (`shipped→delivered`, `3→5`, `1` row) |
| 4 | Breaking schema (renamed, extra, bad type) + alert | **Synthetic** (Postgres 16 CI) | **PASS** (`SchemaContractError` + `ALERT`, `0` mutation) |
| 5 | Exact source-to-mart + quarantine reconciliation | Real Olist (Postgres 16) + Synthetic CI | **PASS** (`0` row diff, `0.00 BRL` diff) |
| 6 | Grain, `not_null`, & referential integrity (`dbt build`) | Real Olist (Postgres 16) + Synthetic CI | **PASS** (`PASS=21, ERROR=0`, incl. 3 `relationships` RI tests) |

## 3. Real Olist Reconciliation (25 Monthly Drops, Postgres 16 + `dbt build`)
- **Orders:** `98,832` loaded + `609` quarantined (`unavailable` business rule) = **`99,441`** CSV rows (`0` diff).
- **Order Items:** `112,643` in `marts.fct_order_items` + `7` quarantined (`parent_order_quarantined`) = **`112,650`** CSV rows (`0` diff).
- **Money (BRL):** Price `13,589,636.01 + 2,007.69 = 13,591,643.70` (`0.00` diff); Freight `2,251,776.74 + 132.80 = 2,251,909.54` (`0.00` diff).

## 4. Four Real Bugs Caught on Real Data
1. **Unreviewed orders & orphan mart items *(caught on SQLite)*:** `754` valid orders had `NULL` `review_score`; `609` `unavailable` orders left `7` orphan items. Fixed in `08b05a9`.
2. **Quarantine rerun duplication *(caught on SQLite)*:** `quarantine_orders` doubled (`1,363 → 2,726`) on Pass 2. Fixed in `08b05a9`.
3. **Postgres `TIMESTAMP` strictness *(caught on Postgres 16)*:** `NaN` in `order_delivered_customer_date` failed `DatatypeMismatch`. Fixed in `e26ff90`.
4. **Wrong `dbt` grain test *(caught on Postgres 16 + `dbt build`)*:** `unique` on `order_id` failed on `9,802` real multi-item orders. Fixed with composite `order_item_key` in `e26ff90`.
