# ~/airflow/dags/hello_airflow.py
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="hello_airflow",
    start_date=datetime(2025, 11, 15),
    schedule=None,  # Manual trigger only
    catchup=False,
    tags=["kenya", "de_clerke"],
    description="First DAG by @de_clerke in Kenya"
) as dag:

    hello_task = BashOperator(
        task_id="say_hello",
        bash_command='echo "Hello, Airflow! From @de_clerke in Kenya at 9:17 PM EAT!"'
    )