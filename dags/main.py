from airflow import DAG  
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "admin",
    "retries": 5,
    "retry_delay": timedelta(minutes=2)
}


def greeting(ti):
    age = ti.xcom_pull(task_ids = "second_task", key = "age")
    name = ti.xcom_pull(task_ids = "name_task", key = "name")
    intention = ti.xcom_pull(task_ids = "name_task", key = "intention")
    print(f"name is {name} and intention is {intention} of age {age}")
    
def get_age(ti):
    ti.xcom_push(key = "age", value = "50")
    
def get_name(name,intention,ti):
    ti.xcom_push(key = "name",value = name)
    ti.xcom_push(key = "intention",value = intention)
    
    
with DAG(
    dag_id = "airflow_task_new_v3_catchup",
    default_args = default_args,
    description = "first task created ",
    start_date = datetime(2025,2,26,14),
    schedule_interval = "*/3 * * * *",
    catchup = True
) as dag:
    
    task1 = BashOperator(
        task_id = "first_task",
        bash_command = "echo this is my first task",
    )
    
    task2 = PythonOperator(
        task_id = "second_task",
        python_callable = get_age,
    )
    
    task3 = PythonOperator(
        task_id = "final_details",
        python_callable = greeting,
    )
    
    task4 = PythonOperator(
        task_id = "name_task",
        python_callable = get_name,
        op_kwargs = {"name":"ravi","intention":"studying"}
    )
    
    task1>>[task2,task4]>>task3
    
    