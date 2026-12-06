FROM apache/airflow:2.10.5

USER airflow
RUN pip install --no-cache-dir \
    "numpy==1.26.4" "pandas==2.1.4" "pyarrow==19.0.0" \
    papermill ipykernel nbformat python-dotenv duckdb matplotlib seaborn
RUN pip install --no-cache-dir --no-deps kafka-python-ng
RUN python -m venv /opt/airflow/dbt_venv && \
    /opt/airflow/dbt_venv/bin/pip install --no-cache-dir \
        "dbt-core==1.12.7" "dbt-postgres==1.11.0" && \
    ln -sf /opt/airflow/dbt_venv/bin/dbt /home/airflow/.local/bin/dbt
RUN python -m venv /opt/airflow/ml_venv && \
    /opt/airflow/ml_venv/bin/pip install --no-cache-dir \
        "numpy==2.5.5" "pandas==3.1.1" "pyarrow==26.0.1" "scipy==1.18.1" \
        "scikit-learn==1.9.1" "joblib==1.6.0" "skops==0.16.0" \
        "sqlalchemy==2.1.9" "psycopg2-binary==2.9.13" "python-dotenv==1.2.4"
RUN python -m ipykernel install --user --name python3
RUN python -c "import numpy, pandas, pyarrow, sqlalchemy, kafka; print(numpy.__version__, pandas.__version__, pyarrow.__version__, sqlalchemy.__version__, kafka.__version__)"
