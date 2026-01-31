from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

def start_number(**context):
    context['ti'].xcom_push(key="current_value",value=10)
    print("starting number 10")

def add_five(**context):
    current_value=context['ti'].xcom_pull(key="current_value",task_ids="start_task")
    new_value=current_value+5
    context['ti'].xcom_push(key="current_value",value=new_value)
    print(current_value,"+ 5 =",new_value)

def multiply_by_two(**context):
    current_value=context['ti'].xcom_pull(key="current_value",task_ids="add_five_task")
    new_value=current_value*2
    context['ti'].xcom_push(key="current_value",value=new_value)
    print(current_value,"x 2 =",new_value)

def subract_by_three(**context):
    current_value=context['ti'].xcom_pull(key="current_value",task_ids="mul_two_task")
    new_value=current_value-3
    context['ti'].xcom_push(key="current_value",value=new_value)
    print(current_value,"- 3 =",new_value)

#give previous task info in task id , its just an indication

def square_number(**context):
    current_value=context['ti'].xcom_pull(key="current_value",task_ids="sub_three_task")
    new_value=current_value**2
    context['ti'].xcom_push(key="current_value",value=new_value)
    print(current_value,"^ 2 =",new_value)

with DAG(
    dag_id="math_sequence_dag",
    start_date=datetime(2023,1,1),
    schedule_interval='@once',
    catchup=False
) as dag :
    start_task=PythonOperator(task_id="start_task",python_callable=start_number,provide_context=True)
    add_five_task=PythonOperator(task_id="add_five_task",python_callable=add_five,provide_context=True)
    mul_two_task=PythonOperator(task_id="mul_two_task",python_callable=multiply_by_two,provide_context=True)
    sub_three_task=PythonOperator(task_id="sub_three_task",python_callable=subract_by_three,provide_context=True)
    square_number_task=PythonOperator(task_id="square_number_task",python_callable=square_number,provide_context=True)

    ##set dependencies
    start_task>>add_five_task>>mul_two_task>>sub_three_task>>square_number_task
