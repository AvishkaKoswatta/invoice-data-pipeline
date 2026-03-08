# type: ignore
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# -----------------------------
# Default args
# -----------------------------
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

# -----------------------------
# DAG definition
# -----------------------------
with DAG(
    dag_id="dbt_pipeline",
    default_args=default_args,
    description="DBT pipeline: snapshots → bronze → silver → gold",
    schedule_interval="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["dbt", "pipeline"],
) as dag:

    # -----------------------------
    # 1️⃣ DBT snapshots
    # -----------------------------
    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=(
            "dbt snapshot "
            "--project-dir /opt/airflow/dbt "
            "--profiles-dir /home/airflow/.dbt"
        ),
    )

    # -----------------------------
    # 2️⃣ Bronze layer
    # -----------------------------
    dbt_run_bronze = BashOperator(
        task_id="dbt_run_bronze",
        bash_command=(
            "dbt run "
            "--project-dir /opt/airflow/dbt "
            "--profiles-dir /home/airflow/.dbt "
            "--select bronze"
        ),
    )

    # -----------------------------
    # 3️⃣ Silver layer
    # -----------------------------
    dbt_run_silver = BashOperator(
        task_id="dbt_run_silver",
        bash_command=(
            "dbt run "
            "--project-dir /opt/airflow/dbt "
            "--profiles-dir /home/airflow/.dbt "
            "--select silver"
        ),
    )

    # -----------------------------
    # 4️⃣ Gold layer (facts & dims)
    # -----------------------------
    # Optional: split gold into dims first, then facts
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

    # -----------------------------
    # DAG dependencies
    # -----------------------------
    
    dbt_run_bronze >> dbt_run_silver >> dbt_snapshot >> dbt_run_dim_gold >> dbt_run_fact_gold