from airflow.decorators import task,dag   
from datetime import datetime, timedelta

default_args = {"owner":"admin","retries":5,"retry_delay":timedelta(minutes=10)}
@dag(dag_id = "decorator_methord",
     default_args = default_args,
     start_date = datetime(2025,2,27,4),
     schedule_interval = '@daily')  
def hello_new_task():
    @task
    def get_name():
        return "Jerry"
    @task
    def get_age():
        return 24
    @task
    def final_task(name,age):
        print(f"age is {age} and name is {name}")
    
    name = get_name()
    age = get_age() 
    final_task(name,age)

greet_dag = hello_new_task()