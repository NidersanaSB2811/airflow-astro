#taskflow api
'''
Apache Airflow introduced the TaskFlow API which allows you to create tasks
 using Python decorators like @task. This is a cleaner and more intuitive way 
 of writing tasks without needing to manually use operators like PythonOperator
'''
from airflow import DAG
from airflow.operators.python import PythonOperator #used to define task based on a python function
from datetime import datetime
from airflow.decorators import task

with DAG(
    dag_id="math_sequence_with_taskflow",
    start_date=datetime(2023,1,1),
    schedule_interval='@once',
    catchup=False,
)as dag:
    
    #task 1
    @task
    def start_number():
        initial_value=10
        print("starting number",initial_value)
        return initial_value
    
    @task
    def add_five(number):
        new_value=number+5
        return new_value
    
    @task
    def subract_three(number):
        new_value=number-3
        return new_value
    
    start_value=start_number()
    added_value=add_five(start_value)
    subracted_value=subract_three(added_value)
    #so we no need to use xcom also

