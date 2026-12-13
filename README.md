# DataFlow — End-to-End E-Commerce ELT Platform (Postgres 16 + dbt)

> **Headline:** *Real data exposed bugs that my synthetic tests missed.*

Multi-source monthly ELT pipeline (CSV, JSON status events, FX rates) with strict pre-load schema contracts, composite-key quarantine tables, and a 4-model `dbt` star schema (`dim_customer`, `dim_product`, `dim_seller`, `fct_order_items`) verified on **25 months of real Olist data** (`99,441` orders, `112,650` items) using a **local Docker Postgres 16 container + `dbt build`** (`PASS=21, ERROR=0`, exact `0.00 BRL` reconciliation, identical Pass 2 rerun).

Read the full write-up (including all 4 real bugs caught on real data and the 6-gate pass table) in [docs/case-study-dataflow.md](docs/case-study-dataflow.md).

## Quick start (zero-account local demo)

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
.\.venv\Scripts\python.exe -m dataflow.cli demo
.\.venv\Scripts\python.exe -m streamlit run app/dashboard.py
```

## Verify
```powershell
.\.venv\Scripts\ruff.exe check src tests app airflow scripts
.\.venv\Scripts\python.exe -m pytest -q
```
