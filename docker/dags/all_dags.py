# type: ignore
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator
from datetime import datetime, timedelta
import csv
import os

 
# Config
 
TABLES = ["customers", "invoices", "line_items", "payments"]
UPDATE_COLUMNS = {
    "customers": ["firstname", "lastname", "phone", "city", "email", "updated_at"],
    "invoices": ["customer_id","invoice_number","invoice_date","due_date","total_amount","status","updated_at"],
    "line_items": ["invoice_id","product_name","quantity","unit_price","line_total"],
    "payments": ["invoice_id","amount_paid","payment_date","method","updated_at"]
}
PRIMARY_KEYS = {
    "customers": "customer_id",
    "invoices": "invoice_id",
    "line_items": "item_id",
    "payments": "payment_id"
}
S3_BUCKET = "daily-invoice-pipeline"
S3_PREFIX = "raw/"
LOCAL_TMP_DIR = "/tmp/invoice_csvs"

os.makedirs(LOCAL_TMP_DIR, exist_ok=True)

# -----------------------------
# Functions
# -----------------------------
def export_table_to_s3(table_name: str, **kwargs):
    pg_hook = PostgresHook(postgres_conn_id="pg_con")
    s3_hook = S3Hook(aws_conn_id="pg_to_s3_con")
    #execution_date = kwargs.get("ds")
    execution_date = datetime.now().strftime("%Y-%m-%d")
    start_datetime = execution_date + " 00:00:00"
    end_datetime = execution_date + " 23:59:59"
    local_file = os.path.join(LOCAL_TMP_DIR, f"{table_name}.csv")

    with pg_hook.get_conn() as conn:
        with conn.cursor() as cur:

            # for line_items updated_at only exists
            if table_name == "line_items":
                query = f"""
                    SELECT *
                    FROM {table_name}
                    WHERE created_at >= %s AND created_at <= %s
                """
                cur.execute(query, (start_datetime, end_datetime))
            else:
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
            with open(local_file, "w", newline="") as f:
                writer = csv.writer(f)
                writer.writerow(colnames)
                writer.writerows(rows)

    s3_key = f"{S3_PREFIX}{table_name}/{execution_date}.csv"
    s3_hook.load_file(filename=local_file, key=s3_key, bucket_name=S3_BUCKET, replace=True)
    print(f"{table_name}.csv uploaded to s3://{S3_BUCKET}/{s3_key}")
    os.remove(local_file)

 
# DAG
 
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="full_invoice_pipeline",
    default_args=default_args,
    description="Full incremental pipeline: Postgres → S3 → Snowflake → DBT",
    schedule_interval="@daily",
    start_date=datetime(2026, 3, 7),
    catchup=False,
    max_active_runs=1,
    tags=["invoice", "incremental", "dbt"],
) as dag:

    
    # Dummy start/end tasks
    
    start = DummyOperator(task_id="start")
    end_s3 = DummyOperator(task_id="end_s3")
    end_sf = DummyOperator(task_id="end_snowflake")

    
    # Export Postgres → S3
     
    s3_tasks = {}
    for table in TABLES:
        task = PythonOperator(
            task_id=f"export_{table}_to_s3",
            python_callable=export_table_to_s3,
            op_args=[table],
            provide_context=True
        )
        start >> task >> end_s3
        s3_tasks[table] = task


# S3 → Snowflake RAW (staging + merge)

    sf_tasks = {}
    for table in TABLES:
        # Copy CSV from S3 to staging
        copy_to_stg = SnowflakeOperator(
            task_id=f"copy_{table}_to_stg",
            snowflake_conn_id="s3_to_sf_con",
            sql=f"""
            COPY INTO invoice_sf_db.RAW.{table}_stg
            FROM @invoice_stage/{table}/
            PATTERN = '.*{{{{ macros.datetime.now().strftime("%Y-%m-%d") }}}}\\.csv'
            FILE_FORMAT = (FORMAT_NAME = invoice_format)
            ON_ERROR = 'CONTINUE';
            """
        )

        # Prepare MERGE SQL
        all_cols = UPDATE_COLUMNS[table].copy()  # avoid mutating the dict
        # pk_col = f"{table[:-1]}_id"
        pk_col = PRIMARY_KEYS[table]
        all_cols.insert(0, pk_col)  # include primary key in columns
        insert_cols = ", ".join(all_cols)
        insert_vals = ", ".join([f"source.{col}" for col in all_cols])
        update_cols = ", ".join([f"target.{col}=source.{col}" for col in UPDATE_COLUMNS[table]])

        merge_sql = f"""
        MERGE INTO invoice_sf_db.RAW.{table} AS target
        USING invoice_sf_db.RAW.{table}_stg AS source
        ON target.{pk_col} = source.{pk_col}
        WHEN MATCHED THEN UPDATE SET {update_cols}
        WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals});
        """

        merge_task = SnowflakeOperator(
            task_id=f"merge_{table}_stg_to_main",
            snowflake_conn_id="s3_to_sf_con",
            sql=merge_sql
        )

        # Truncate staging table
        truncate_task = SnowflakeOperator(
            task_id=f"truncate_{table}_stg",
            snowflake_conn_id="s3_to_sf_con",
            sql=f"TRUNCATE TABLE invoice_sf_db.RAW.{table}_stg;"
        )

        # Chain tasks: copy → merge → truncate → end
        end_s3 >> copy_to_stg >> merge_task >> truncate_task >> end_sf

        sf_tasks[table] = merge_task  # keep reference if needed

   
    # DBT Pipeline
   
    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=(
            "dbt snapshot --project-dir /opt/airflow/dbt --profiles-dir /home/airflow/.dbt"
        ),
    )
    dbt_run_bronze = BashOperator(
        task_id="dbt_run_bronze",
        bash_command=(
            "dbt run --project-dir /opt/airflow/dbt --profiles-dir /home/airflow/.dbt --select bronze"
        ),
    )
    dbt_run_silver = BashOperator(
        task_id="dbt_run_silver",
        bash_command=(
            "dbt run --project-dir /opt/airflow/dbt --profiles-dir /home/airflow/.dbt --select silver"
        ),
    )
    dbt_run_dim_gold = BashOperator(
        task_id="dbt_run_dim_gold",
        bash_command=(
            "dbt run --project-dir /opt/airflow/dbt --profiles-dir /home/airflow/.dbt --select gold.dim.dim_*"
        ),
    )
    dbt_run_fact_gold = BashOperator(
        task_id="dbt_run_fact_gold",
        bash_command=(
            "dbt run --project-dir /opt/airflow/dbt --profiles-dir /home/airflow/.dbt --select gold.fact.fact_*"
        ),
    )

    
    #DBT dependencies
    
    end_sf >> dbt_run_bronze
    dbt_run_bronze >> dbt_run_silver >> dbt_snapshot >> dbt_run_dim_gold >> dbt_run_fact_gold