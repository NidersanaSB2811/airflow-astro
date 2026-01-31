from airflow import DAG
from airflow.operators.python import PythonOperator #used to define task based on a python function
from datetime import datetime

##inside dag we need to have task which will be having dependencies ...
#defining task 1

def preprocess_data():
    print("preprocessing data...")

#defining task 2
def train_model():
    print("training model...")

#define task 3
def evaluate_model():
    print("evaluate models...")

##define the DAG
#1st param the name of the dag
with DAG(
    'ml_pipeline',
    start_date=datetime(2024,1,1),
    schedule_interval="@weekly"
)as dag:
    #define task
    preprocess=PythonOperator(task_id="preprocess_task",python_callable=preprocess_data)
    train=PythonOperator(task_id="train_task",python_callable=train_model)
    evaluate=PythonOperator(task_id="evaluate_task",python_callable=evaluate_model)
    #now define in which order we need to execute

    #set dependencies
    preprocess>>train>>evaluate