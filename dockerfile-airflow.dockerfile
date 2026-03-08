FROM apache/airflow:2.9.3-python3.10

USER airflow

RUN pip install --no-cache-dir \
    dbt-core==1.6.9 \
    dbt-snowflake==1.6.3 \
    apache-airflow-providers-snowflake