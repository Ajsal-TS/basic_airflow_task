from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator as PostgresOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "admin",
    "retries": 2,
    "retry_interval": timedelta(minutes=5),
}

with DAG(
    dag_id="postgress",
    schedule_interval="05 16 * * *",  # Runs at 14:55 UTC (8:25 PM IST)
    description="study postgres connection",
    default_args=default_args,
    start_date=datetime(2025, 3, 7),
    catchup=False
) as dag:

    create_table = PostgresOperator(
        task_id="create_table",
        conn_id="postgres_conn",
        sql="""CREATE TABLE IF NOT EXISTS test (
            id SERIAL PRIMARY KEY,
            name VARCHAR(100) NOT NULL,
            age INT)"""
    )

    insert_row = PostgresOperator(
        task_id="insert_row",
        conn_id="postgres_conn",
        sql="INSERT INTO test (name, age) VALUES ('John Doe', 30);"
    )

    delete_row = PostgresOperator(
        task_id="delete_row",
        conn_id="postgres_conn",
        sql="DELETE FROM test WHERE name='John Doe';"
    )

    create_table>> delete_row  >> insert_row
