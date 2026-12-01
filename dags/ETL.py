from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator


def extract():
    print("Extracting data...")
    return {"name": "Amr", "age": 25}


def transform():
    print("Transforming data...")
    print("Cleaning data...")


def load():
    print("Loading data into database...")
    print("ETL Pipeline completed!")


with DAG(
    dag_id="simple_etl_simulation",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["practice", "etl"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract",
        python_callable=extract,
    )

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=transform,
    )

    load_task = PythonOperator(
        task_id="load",
        python_callable=load,
    )

    extract_task >> transform_task >> load_task
