#type: ignore
from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from datetime import datetime

TABLES = ["customers", "invoices", "line_items", "payments"]

with DAG(
    dag_id="s3_to_sf",
    start_date=datetime(2026, 3, 7),
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1
) as dag:

   

    for table in TABLES:
        copy_task = SnowflakeOperator(
            task_id=f"copy_{table}_from_s3",
            snowflake_conn_id="s3_to_sf_con",
            sql=f"""
            COPY INTO invoice_sf_db.RAW.{table}
            FROM @invoice_stage/{table}/
            PATTERN = '.*{{{{ ds }}}}\\.csv'
            FILE_FORMAT = (FORMAT_NAME = invoice_format)
            ON_ERROR = 'CONTINUE';
            """
        )
        

    

    