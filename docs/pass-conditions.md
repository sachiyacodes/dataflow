# DataFlow — Pre-Committed Pass Conditions (v2)

**Question:** Can the pipeline ingest changing data, recover from failure, and produce reconciled star-schema tables?

**Data:** Olist Brazilian E-Commerce (Kaggle, 2016–2018, CC BY-NC-SA 4.0). Changes, late records, and failures are synthetic test cases applied to the pipeline.

## Pass Conditions (ALL must hold)
1. **Rerun idempotency:** Running the same monthly load twice changes no row counts or money totals.
2. **Crash recovery:** An interrupted and restarted load matches an uninterrupted load exactly.
3. **Late and changed records:** Late status updates and changed records follow the written upsert policy without creating duplicate keys.
4. **Breaking schema failure:** A breaking schema change (missing required column or invalid contract) is quarantined or fails loudly.
5. **Exact reconciliation:** Source-to-mart row counts reconcile exactly after listed filters; money totals reconcile within `0.01`.
6. **Grain, RI, and failure alerts:** Postgres 16 in GitHub Actions runs ingestion, `dbt build`, and `dbt test` (grain + referential integrity), and a forced failure produces a readable alert.
