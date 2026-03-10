# type: ignore
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

 
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

 
with DAG(
    dag_id="dbt_pipeline",
    default_args=default_args,
    description="DBT pipeline: snapshots → bronze → silver → gold",
    schedule_interval="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["dbt", "pipeline"],
) as dag:

    
    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=(
            "dbt snapshot "
            "--project-dir /opt/airflow/dbt "
            "--profiles-dir /home/airflow/.dbt"
        ),
    )

    
    dbt_run_bronze = BashOperator(
        task_id="dbt_run_bronze",
        bash_command=(
            "dbt run "
            "--project-dir /opt/airflow/dbt "
            "--profiles-dir /home/airflow/.dbt "
            "--select bronze"
        ),
    )

   
    dbt_run_silver = BashOperator(
        task_id="dbt_run_silver",
        bash_command=(
            "dbt run "
            "--project-dir /opt/airflow/dbt "
            "--profiles-dir /home/airflow/.dbt "
            "--select silver"
        ),
    )

    
    dbt_run_dim_gold = BashOperator(
        task_id="dbt_run_dim_gold",
        bash_command=(
            "dbt run "
            "--project-dir /opt/airflow/dbt "
            "--profiles-dir /home/airflow/.dbt "
            "--select gold.dim.dim_*"
        ),
    )

    dbt_run_fact_gold = BashOperator(
        task_id="dbt_run_fact_gold",
        bash_command=(
            "dbt run "
            "--project-dir /opt/airflow/dbt "
            "--profiles-dir /home/airflow/.dbt "
            "--select gold.fact.fact_*"
        ),
    )

    
    
    dbt_run_bronze >> dbt_run_silver >> dbt_snapshot >> dbt_run_dim_gold >> dbt_run_fact_gold