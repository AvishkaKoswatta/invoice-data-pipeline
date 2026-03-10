#type: ignore

# from airflow import DAG
# from airflow.operators.python import PythonOperator
# from airflow.providers.postgres.hooks.postgres import PostgresHook
# from airflow.providers.amazon.aws.hooks.s3 import S3Hook
# from datetime import datetime
# import csv
# import os

# TABLES = ["customers", "invoices", "line_items", "payments"]
# S3_BUCKET = "daily-invoice-pipeline"
# S3_PREFIX = "raw/"
# LOCAL_TMP_DIR = "/tmp/invoice_csvs"

# os.makedirs(LOCAL_TMP_DIR, exist_ok=True)


# def export_table_to_s3(table_name: str, **kwargs):

#     pg_hook = PostgresHook(postgres_conn_id="pg_con")
#     s3_hook = S3Hook(aws_conn_id="pg_to_s3_con")

#     local_file = os.path.join(LOCAL_TMP_DIR, f"{table_name}.csv")

#     with pg_hook.get_conn() as conn:
#         with conn.cursor() as cur:

#             cur.execute(f"SELECT * FROM {table_name}")
#             rows = cur.fetchall()
#             colnames = [desc[0] for desc in cur.description]

#             with open(local_file, "w", newline="") as f:
#                 writer = csv.writer(f)
#                 writer.writerow(colnames)
#                 writer.writerows(rows)

#     execution_date = kwargs.get("ds")

#     # Better S3 folder structure
#     s3_key = f"{S3_PREFIX}{table_name}/{execution_date}.csv"

#     s3_hook.load_file(
#         filename=local_file,
#         key=s3_key,
#         bucket_name=S3_BUCKET,
#         replace=True
#     )

#     print(f"{table_name}.csv uploaded to s3://{S3_BUCKET}/{s3_key}")

#     os.remove(local_file)


# with DAG(
#     dag_id="postgres_to_s3_csv",
#     start_date=datetime(2026, 3, 7),
#     schedule_interval="@daily",
#     catchup=False,
#     max_active_runs=1
# ) as dag:

#     for table in TABLES:

#         PythonOperator(
#             task_id=f"export_{table}_to_s3",
#             python_callable=export_table_to_s3,
#             op_args=[table]
#         )



#type: ignore
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from datetime import datetime, timedelta
import csv
import os

TABLES = ["customers", "invoices", "line_items", "payments"]
S3_BUCKET = "daily-invoice-pipeline"
S3_PREFIX = "raw/"
LOCAL_TMP_DIR = "/tmp/invoice_csvs"

os.makedirs(LOCAL_TMP_DIR, exist_ok=True)

def export_table_to_s3(table_name: str, **kwargs):
    """
    Export only today's created/updated rows from Postgres to S3 as CSV
    """
    pg_hook = PostgresHook(postgres_conn_id="pg_con")
    s3_hook = S3Hook(aws_conn_id="pg_to_s3_con")

    execution_date = kwargs.get("ds")  # Airflow execution date "YYYY-MM-DD"
    start_datetime = execution_date + " 00:00:00"
    end_datetime = execution_date + " 23:59:59"

    local_file = os.path.join(LOCAL_TMP_DIR, f"{table_name}.csv")

    with pg_hook.get_conn() as conn:
        with conn.cursor() as cur:

            # Efficient date range query using >= and < (can use indexes)
            query = f"""
                SELECT *
                FROM {table_name}
                WHERE (created_at >= %s AND created_at <= %s)
                   OR (updated_at >= %s AND updated_at <= %s)
            """
            cur.execute(query, (start_datetime, end_datetime, start_datetime, end_datetime))

            rows = cur.fetchall()
            if not rows:
                print(f"No new or updated rows for table {table_name} on {execution_date}. Skipping S3 upload.")
                return

            colnames = [desc[0] for desc in cur.description]

            # Write CSV locally
            with open(local_file, "w", newline="") as f:
                writer = csv.writer(f)
                writer.writerow(colnames)
                writer.writerows(rows)

    # Upload to S3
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
    dag_id="postgres_to_s3_incremental",
    start_date=datetime(2026, 3, 7),
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1
) as dag:

    for table in TABLES:
        PythonOperator(
            task_id=f"export_{table}_to_s3",
            python_callable=export_table_to_s3,
            op_args=[table],
            provide_context=True
        )