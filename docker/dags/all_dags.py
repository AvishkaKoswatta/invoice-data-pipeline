#type: ignore
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from datetime import datetime
import csv
import os

TABLES = ["customers", "invoices", "line_items", "payments"]
S3_BUCKET = "daily-invoice-pipeline"
S3_PREFIX = "raw/"
LOCAL_TMP_DIR = "/tmp/invoice_csvs"

os.makedirs(LOCAL_TMP_DIR, exist_ok=True)

def export_table_to_s3(table_name: str, **kwargs):

    pg_hook = PostgresHook(postgres_conn_id="pg_con")
    s3_hook = S3Hook(aws_conn_id="pg_to_s3_con")

    local_file = os.path.join(LOCAL_TMP_DIR, f"{table_name}.csv")

    with pg_hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute(f"SELECT * FROM {table_name}")
            rows = cur.fetchall()
            colnames = [desc[0] for desc in cur.description]

            with open(local_file, "w", newline="") as f:
                writer = csv.writer(f)
                writer.writerow(colnames)
                writer.writerows(rows)

    execution_date = kwargs.get("ds")
    s3_key = f"{S3_PREFIX}{table_name}/{execution_date}.csv"

    s3_hook.load_file(
        filename=local_file,
        key=s3_key,
        bucket_name=S3_BUCKET,
        replace=True
    )

    print(f"{table_name}.csv uploaded to s3://{S3_BUCKET}/{s3_key}")
    os.remove(local_file)


with DAG(
    dag_id="postgres_to_s3_to_snowflake",
    start_date=datetime(2026, 3, 7),
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1
) as dag:

    for table in TABLES:

        # 1️⃣ Export Postgres → S3
        export_task = PythonOperator(
            task_id=f"export_{table}_to_s3",
            python_callable=export_table_to_s3,
            op_args=[table]
        )

        # 2️⃣ Copy S3 → Snowflake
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

        # ⚡ Set dependency: S3 upload must finish before COPY
        export_task >> copy_task