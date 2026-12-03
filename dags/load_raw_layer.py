from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="load_raw_layer",
    start_date=pendulum.datetime(2026, 11, 19, tz="Asia/Yekaterinburg"),
    schedule="0 3 * * *",
    max_active_runs=1,
) as dag:
    BashOperator(
        task_id="load_raw_layer",
        bash_command=(
            "uv run --no-project --env-file .env.airflow "
            "/home/airflow/spark-venv/bin/python -m scripts.load_raw_layer"
        ),
        cwd="/home/airflow/project",
        retries=1,
        retry_delay=timedelta(minutes=5),
        execution_timeout=timedelta(hours=2),
    )
