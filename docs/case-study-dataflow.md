# DataFlow — End-to-End E-Commerce ELT Case Study

> **Status: Complete & verified on live Postgres 16 + `dbt build` across all 25 months of real Olist data** (local Docker `postgres:16-alpine` + GitHub Actions CI).

## 1. Question & Provenance
- **Question:** Can the pipeline ingest changing data, recover from mid-write failure, and produce reconciled star-schema tables?
- **Pre-run pass-conditions commit:** `1c4f817` (`docs/pass-conditions.md`).
- **Dataset:** Olist Brazilian E-Commerce (Kaggle, 2016–2018, CC BY-NC-SA 4.0). Raw CSVs are git-ignored. Failure, interruption, late-record, and schema-break tests in CI are **synthetic**.

## 2. Full Real Olist Reconciliation (25 Monthly Drops, Postgres 16 + `dbt build`)

| Stage | Orders | Order Items | Price (BRL) | Freight (BRL) |
|---|---:|---:|---:|---:|
| **Raw CSVs (`data/raw/`)** | `99,441` | `112,650` | `13,591,643.70` | `2,251,909.54` |
| **Loaded (`raw.*` on Postgres 16)** | `98,832` | `112,643` | `13,589,636.01` | `2,251,776.74` |
| **Quarantined (`unavailable` / `parent_order_quarantined`)** | `609` | `7` | `2,007.69` | `132.80` |
| **Mart (`marts.fct_order_items` via `dbt build`)** | — | `112,643` | `13,589,636.01` | `2,251,776.74` |
| **Mart + Quarantined vs Raw CSV** | **`99,441` (`0` diff)** | **`112,650` (`0` diff)** | **`13,591,643.70` (`0.00` diff)** | **`2,251,909.54` (`0.00` diff)** |

- **`dbt build` (Pass 1 & Pass 2):** `1` table model + `6` data tests (`not_null`, composite `unique` on `order_item_key`) → **`PASS=7, WARN=0, ERROR=0, SKIP=0`**.
- **Second identical pass (same Postgres 16 DB, no reset):** `0` new orders inserted; `raw_orders` (`98,832`), `quarantine_orders` (`609`), `quarantine_order_items` (`7`), and `marts.fct_order_items` (`112,643` rows / `13,589,636.01 BRL`) all stayed **100% identical**.

## 3. Four Real Bugs Caught by Running Real Data on Postgres 16
Every synthetic CI test passed before real Olist touched Postgres 16. Running real data exposed four genuine bugs:
1. **Unreviewed orders & orphan mart items:** `754` real orders had `NULL` `review_score` and were wrongly rejected; another `609` orders had Olist's `unavailable` status (excluded as an explicit business rule), leaving `7` items orphaned. **Fix:** allowed `NULL` `review_score` and added `quarantine_order_items` (`parent_order_quarantined`) so `source == mart + quarantined` reconciles to `0.00 BRL`.
2. **Quarantine rerun duplication:** On Pass 2, `quarantine_orders` doubled (`1,363 → 2,726`) because it lacked a primary key / `ON CONFLICT DO NOTHING`. **Fix:** added composite primary keys and asserted quarantine counts in Gate 1.
3. **Postgres `TIMESTAMP` strictness:** Undelivered real Olist orders had `NaN` in `order_delivered_customer_date`; SQLite accepted it silently, but Postgres 16 threw `DatatypeMismatch: double precision`. **Fix:** explicit `NaN → None` coercion for nullable columns.
4. **Wrong `dbt` grain test:** Synthetic fixtures had 1 item per order, so `unique` on `order_id` passed in CI—but real Olist failed with **`9,802` multi-item orders**. **Fix:** added composite `order_item_key = order_id || '-' || order_item_id` and tested `unique` on the true grain.

*(Minor tooling notes: CI #2 failed lint on an unused `pandas` import; Windows SQLite temp-dir cleanup required `ignore_cleanup_errors=True`.)*
