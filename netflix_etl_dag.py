# ~/airflow/dags/netflix_etl_dag.py
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.trigger_rule import TriggerRule
import os
import logging

# Import your functions
from etl_functions import (
    extract, transform, load, get_summary,
    save_top_countries, get_kenya_movies, count_indian_tv_shows
)

default_args = {
    'owner': 'faust',
    'depends_on_past': False,
    'start_date': datetime(2025, 11, 17),
    'email_on_failure': True,
    'email': ['idankan751@gmail.com'],
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'netflix_etl_dag',
    default_args=default_args,
    description='Netflix ETL with Kenyan pride',
    schedule_interval='@daily',
    catchup=False,
    tags=['netflix', 'kenya', 'etl'],
)

# 28. Wait for file
wait_for_file = FileSensor(
    task_id='wait_for_netflix_file',
    filepath='/mnt/c/Users/Administrator/airflow/dags/netflix_titles.csv',
    fs_conn_id='fs_default',
    poke_interval=30,
    timeout=600,
    mode='poke',
    dag=dag,
)

# Tasks
start = BashOperator(
    task_id='start',
    bash_command='echo "Starting Netflix ETL by @de_clerke in Kenya!"',
    dag=dag,
)

extract_task = PythonOperator(
    task_id='extract',
    python_callable=extract,
    dag=dag,
)

def transform_wrapper(**context):
    df = context['task_instance'].xcom_pull(task_ids='extract')
    transformed_df = transform(df)
    context['task_instance'].xcom_push(key='transformed_df', value=transformed_df)
    return transformed_df

transform_task = PythonOperator(
    task_id='transform',
    python_callable=transform_wrapper,
    provide_context=True,
    dag=dag,
)

def branch_logic(**context):
    df = context['task_instance'].xcom_pull(task_ids='extract')
    return 'transform' if len(df) > 5000 else 'skip_transform'

branch = BranchPythonOperator(
    task_id='check_row_count',
    python_callable=branch_logic,
    provide_context=True,
    dag=dag,
)

skip = BashOperator(
    task_id='skip_transform',
    bash_command='echo "Dataset too small, skipping transform"',
    dag=dag,
)

load_task = PythonOperator(
    task_id='load',
    python_callable=load,
    op_kwargs={'path': '~/airflow/processed/cleaned_netflix.csv'},
    provide_context=True,
    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    dag=dag,
)

summary_task = PythonOperator(
    task_id='generate_summary',
    python_callable=lambda **ctx: get_summary(ctx['task_instance'].xcom_pull(task_ids='transform') or ctx['task_instance'].xcom_pull(task_ids='extract')),
    provide_context=True,
    dag=dag,
)

top_countries = PythonOperator(
    task_id='save_top_countries',
    python_callable=save_top_countries,
    op_kwargs={'path': '~/airflow/processed/top_countries.json'},
    provide_context=True,
    dag=dag,
)

kenya_task = PythonOperator(
    task_id='kenya_movies',
    python_callable=lambda **ctx: logging.info(f"Kenyan titles: {len(get_kenya_movies(ctx['task_instance'].xcom_pull(task_ids='transform') or ctx['task_instance'].xcom_pull(task_ids='extract')))}"),
    provide_context=True,
    dag=dag,
)

final = BashOperator(
    task_id='notify_done',
    bash_command='echo "Netflix ETL Completed Successfully by @de_clerke in Kenya!"',
    trigger_rule=TriggerRule.ALL_SUCCESS,
    dag=dag,
)

# DEPENDENCY FLOW
wait_for_file >> start >> extract_task
extract_task >> branch
branch >> [transform_task, skip] >> load_task
load_task >> [summary_task, top_countries, kenya_task] >> final