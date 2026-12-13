"""Airflow DAG for DataFlow: monthly incremental ingest -> load -> marts -> export."""

from datetime import datetime, timedelta
from pathlib import Path

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:  # Allows importing DAG structure in lightweight CI without full Airflow
    DAG = None
    PythonOperator = None


def run_monthly_batch(**context) -> dict:
    from dataflow.cli import run_demo
    month = context.get("ds", "2023-01")[:7]
    return run_demo(Path("/opt/airflow/dataflow"), months=(month,))[0]


if DAG is not None:
    with DAG(
        dag_id="dataflow_olist_incremental",
        start_date=datetime(2023, 1, 1),
        schedule="@monthly",
        catchup=False,
        default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
        tags=["dataflow", "olist", "warehouse"],
    ) as dag:
        PythonOperator(task_id="ingest_load_and_build_marts", python_callable=run_monthly_batch)
