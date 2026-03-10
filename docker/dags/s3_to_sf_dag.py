# #type: ignore
# from airflow import DAG
# from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
# from datetime import datetime

# TABLES = ["customers", "invoices", "line_items", "payments"]

# with DAG(
#     dag_id="s3_to_sf",
#     start_date=datetime(2026, 3, 7),
#     schedule_interval="@daily",
#     catchup=False,
#     max_active_runs=1
# ) as dag:

   

#     for table in TABLES:
#         copy_task = SnowflakeOperator(
#             task_id=f"copy_{table}_from_s3",
#             snowflake_conn_id="s3_to_sf_con",
#             sql=f"""
#             COPY INTO invoice_sf_db.RAW.{table}
#             FROM @invoice_stage/{table}/
#             PATTERN = '.*{{{{ ds }}}}\\.csv'
#             FILE_FORMAT = (FORMAT_NAME = invoice_format)
#             ON_ERROR = 'CONTINUE';
#             """
#         )
        

    

    
#type: ignore
from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from datetime import datetime

TABLES = ["customers", "invoices", "line_items", "payments"]

# Define which columns to update for each table (excluding primary key)
UPDATE_COLUMNS = {
    "customers": ["firstname", "lastname", "phone", "city", "email", "updated_at"],
    "invoices": ["customer_id","invoice_number","invoice_date","due_date","total_amount","status","updated_at"],
    "line_items": ["invoice_id","product_name","quantity","unit_price","line_total"],
    "payments": ["invoice_id","amount_paid","payment_date","method","updated_at"]
}

with DAG(
    dag_id="s3_to_sf_incremental",
    start_date=datetime(2026, 3, 7),
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1
) as dag:

    for table in TABLES:

        # Step 1: Copy today's CSV into staging
        copy_to_stg = SnowflakeOperator(
            task_id=f"copy_{table}_to_stg",
            snowflake_conn_id="s3_to_sf_con",
            sql=f"""
            COPY INTO invoice_sf_db.RAW.{table}_stg
            FROM @invoice_stage/{table}/
            PATTERN = '.*{{{{ ds }}}}\\.csv'
            FILE_FORMAT = (FORMAT_NAME = invoice_format)
            ON_ERROR = 'CONTINUE';
            """
        )

        # Step 2: Merge staging into main table
        update_cols = ", ".join([f"target.{col} = source.{col}" for col in UPDATE_COLUMNS[table]])
        merge_sql = f"""
        MERGE INTO invoice_sf_db.RAW.{table} AS target
        USING invoice_sf_db.RAW.{table}_stg AS source
        ON target.{table[:-1]}_id = source.{table[:-1]}_id
        WHEN MATCHED THEN UPDATE SET {update_cols}
        WHEN NOT MATCHED THEN INSERT *;
        """

        merge_task = SnowflakeOperator(
            task_id=f"merge_{table}_stg_to_main",
            snowflake_conn_id="s3_to_sf_con",
            sql=merge_sql
        )

        # Step 3: Truncate staging table
        truncate_task = SnowflakeOperator(
            task_id=f"truncate_{table}_stg",
            snowflake_conn_id="s3_to_sf_con",
            sql=f"TRUNCATE TABLE invoice_sf_db.RAW.{table}_stg;"
        )

        # Task order: copy → merge → truncate
        copy_to_stg >> merge_task >> truncate_task