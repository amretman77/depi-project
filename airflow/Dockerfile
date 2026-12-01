FROM apache/airflow:2.10.5

USER airflow
RUN pip install --no-cache-dir \
    "numpy==1.26.4" "pandas==2.1.4" "pyarrow==19.0.0" \
    papermill ipykernel nbformat python-dotenv duckdb matplotlib seaborn
RUN python -m ipykernel install --user --name python3
RUN python -c "import numpy, pandas, pyarrow, sqlalchemy; print(numpy.__version__, pandas.__version__, pyarrow.__version__, sqlalchemy.__version__)"
