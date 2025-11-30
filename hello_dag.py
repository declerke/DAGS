#imports
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
 
#defalt_args


#functions
def say_greet():
print("Hello Guys!!!!")


with DAG(
'hey_dag',
start_date = datetime(2025, 11, 18),
schedule_interval='@hourly'
) as dag:
 
hey_task= PythonOperator(
task_id = 'say_greet',
python_callable = say_greet
)
 
hey_task