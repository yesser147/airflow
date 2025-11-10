import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

def start_task():
    print("🚀 DAG started!")

def middle_task():
    print("🔧 Running middle task...")

def end_task():
    print("✅ DAG finished successfully!")

# Define the DAG
with DAG(
    dag_id="my_dag_name",
    start_date=datetime.datetime(2025, 9, 9),
    schedule="@daily",
    catchup=False
):
    task1 = PythonOperator(
        task_id="start_task",
        python_callable=start_task
    )

    task2 = PythonOperator(
        task_id="middle_task",
        python_callable=middle_task
    )

    task3 = PythonOperator(
        task_id="end_task",
        python_callable=end_task
    )

    # Dependencies: task1 → task2 → task3
    task1 >> task2 >> task3