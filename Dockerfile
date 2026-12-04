FROM apache/airflow:3.1.7

RUN pip install --no-cache-dir "pandas>=2.2,<3"
