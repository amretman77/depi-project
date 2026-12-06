import os

import pendulum
from airflow.operators.python import PythonOperator

from airflow import DAG

PROJECT = "/opt/airflow/project"
NOTEBOOKS = [
    "users",
    "products",
    "distribution_centers",
    "inventory_items",
    "orders",
    "order_items",
    "events",
]


def run_notebook(nb, ds):
    import papermill as pm

    out_dir = f"{PROJECT}/notebooks/runs/{ds}"
    os.makedirs(out_dir, exist_ok=True)
    pm.execute_notebook(
        f"{PROJECT}/notebooks/{nb}.ipynb",
        f"{out_dir}/{nb}.ipynb",
        cwd=f"{PROJECT}/notebooks",
        kernel_name="python3",
    )


def check_parquet():
    missing = [
        nb
        for nb in NOTEBOOKS
        if not os.path.exists(f"{PROJECT}/cleaned_data/{nb}.parquet")
        or os.path.getsize(f"{PROJECT}/cleaned_data/{nb}.parquet") == 0
    ]
    if missing:
        raise FileNotFoundError(f"missing or empty parquet: {missing}")


def load_silver():
    from depi_project.etl.silver.load_script import main

    main()


def build_gold():
    from pathlib import Path

    from dotenv import load_dotenv

    from depi_project.dbconnection.connection import get_engine

    load_dotenv(f"{PROJECT}/.env", override=False)
    sql_text = Path(f"{PROJECT}/sql/gold/galaxy_schema_etl.sql").read_text(encoding="utf-8")

    engine = get_engine()
    raw_conn = engine.raw_connection()
    try:
        with raw_conn.cursor() as cur:
            cur.execute(sql_text)
            if cur.description is not None:
                for row in cur.fetchall():
                    print(row)
        raw_conn.commit()
    except Exception:
        raw_conn.rollback()
        raise
    finally:
        raw_conn.close()


def _run_dbt(*args):
    import shutil
    import subprocess
    from pathlib import Path

    from dotenv import load_dotenv

    load_dotenv(f"{PROJECT}/.env", override=False)

    env = os.environ.copy()
    if not (Path.home() / ".dbt" / "profiles.yml").exists():
        tmp_profiles_dir = Path("/tmp/dbt_profiles")
        tmp_profiles_dir.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(
            f"{PROJECT}/docs/dbt-profiles.example.yml",
            tmp_profiles_dir / "profiles.yml",
        )
        env["DBT_PROFILES_DIR"] = str(tmp_profiles_dir)

    dbt_candidates = [
        "/opt/airflow/dbt_venv/bin/dbt",
        shutil.which("dbt"),
    ]
    if Path(f"{PROJECT}/.venv-dbt/bin/python").exists():
        dbt_candidates.append(f"{PROJECT}/.venv-dbt/bin/dbt")

    dbt_bin = next(
        (p for p in dbt_candidates if p and Path(p).is_file()),
        None,
    )
    if dbt_bin is None:
        raise FileNotFoundError("dbt executable not found in Airflow container or PATH")

    subprocess.run(
        [dbt_bin, *args],
        cwd=f"{PROJECT}/depi_dbt/depi_analytics_new",
        env=env,
        check=True,
    )


def run_dbt_models():
    _run_dbt("run")


def run_dbt_tests():
    _run_dbt("test", "--no-write-json")


def _run_ml(*args):
    import subprocess
    import sys
    from pathlib import Path

    from dotenv import load_dotenv

    load_dotenv(f"{PROJECT}/.env", override=False)

    env = os.environ.copy()
    existing_pythonpath = env.get("PYTHONPATH", "")
    src_path = f"{PROJECT}/src"
    env["PYTHONPATH"] = (
        f"{src_path}:{existing_pythonpath}" if existing_pythonpath else src_path
    )

    py_candidates = [
        "/opt/airflow/ml_venv/bin/python",
    ]
    if Path(f"{PROJECT}/.venv/bin/python").exists():
        py_candidates.append(f"{PROJECT}/.venv/bin/python")
    py_candidates.append(sys.executable)

    py_bin = next(
        (p for p in py_candidates if p and Path(p).is_file()),
        None,
    )
    if py_bin is None:
        raise FileNotFoundError("Python executable not found for ML tasks")

    subprocess.run(
        [py_bin, "-m", "depi_project.ml.runner", *args],
        cwd=PROJECT,
        env=env,
        check=True,
    )


def ensure_ml_models(dag_run=None):
    conf = getattr(dag_run, "conf", None) or {}
    args = ["ensure", "--force-retrain"] if conf.get("retrain_ml") else ["ensure"]
    _run_ml(*args)


def run_ml_predictions():
    _run_ml("predict")


def send_to_kafka():
    from depi_project.streaming.producer import main
    main()


def read_from_kafka():
    from depi_project.streaming.consumer import main
    main()


with DAG(
    dag_id="depi_notebooks_to_silver",
    start_date=pendulum.datetime(2026, 11, 1, tz="Africa/Cairo"),
    schedule="0 2 * * *",
    catchup=False,
    max_active_tasks=3,
    default_args={
        "owner": "amr",
        "retries": 1,
        "retry_delay": pendulum.duration(minutes=2),
    },
    tags=["depi", "etl"],
) as dag:

    notebook_tasks = [
        PythonOperator(
            task_id=f"run_{nb}",
            python_callable=run_notebook,
            op_kwargs={"nb": nb},
        )
        for nb in NOTEBOOKS
    ]

    check = PythonOperator(task_id="check_parquet_files", python_callable=check_parquet)
    load = PythonOperator(task_id="load_silver", python_callable=load_silver)
    gold = PythonOperator(task_id="gold", python_callable=build_gold)
    dbt_run = PythonOperator(task_id="dbt_run", python_callable=run_dbt_models)
    dbt_test = PythonOperator(task_id="dbt_test", python_callable=run_dbt_tests)
    ml_ensure = PythonOperator(task_id="ml_ensure_models", python_callable=ensure_ml_models)
    ml_predict = PythonOperator(task_id="ml_predict", python_callable=run_ml_predictions)

    kafka_send = PythonOperator(task_id="send_to_kafka", python_callable=send_to_kafka)
    kafka_read = PythonOperator(task_id="read_from_kafka", python_callable=read_from_kafka)

    notebook_tasks >> check >> load >> gold >> dbt_run >> dbt_test >> ml_ensure >> ml_predict
    gold >> kafka_send >> kafka_read
