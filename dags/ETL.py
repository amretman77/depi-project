"""Airflow DAG for the DEPI Bronze -> Silver full-refresh ETL."""

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator

from depi_project.etl.pipeline import run_pipeline

with DAG(
    dag_id="depi_bronze_to_silver_etl",
    description=(
        "Full refresh ETL: read Bronze tables, clean them with Pandas, "
        "and replace the Silver tables."
    ),
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["depi", "etl", "silver"],
) as dag:

    run_etl = PythonOperator(
        task_id="run_etl",
        python_callable=run_pipeline,
    )
