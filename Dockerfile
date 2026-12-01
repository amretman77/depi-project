# Extend the official Airflow image with only the Python packages the ETL needs.
# Versions are resolved by the official constraints file, not by the project
# lock file, so Airflow's own dependencies stay intact.
FROM apache/airflow:2.10.2

COPY requirements-airflow.txt /tmp/requirements-airflow.txt

RUN pip install --no-cache-dir \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.2/constraints-3.12.txt" \
    -r /tmp/requirements-airflow.txt
