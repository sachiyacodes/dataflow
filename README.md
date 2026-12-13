# DataFlow — End-to-End E-Commerce Data Engineering Platform

Multi-source ingestion (CSV monthly drops, JSON status events, FX rates), schema contracts with quarantine, idempotent incremental watermark loading, star-schema marts (`dbt/` + SQLite/Postgres), Airflow orchestration, and a Streamlit analytics layer.

## Quick start (zero-account local demo)

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
.\.venv\Scripts\python.exe -m dataflow.cli demo
.\.venv\Scripts\python.exe -m streamlit run app/dashboard.py
```

## Verify

```powershell
.\.venv\Scripts\ruff.exe check src tests app airflow
.\.venv\Scripts\python.exe -m pytest -q
```
