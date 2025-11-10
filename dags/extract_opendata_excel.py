from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import pandas as pd
import psycopg2
from psycopg2 import sql
import os

# -----------------------------
# Default DAG arguments
# -----------------------------
default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# -----------------------------
# Task functions
# -----------------------------
def read_csv(**kwargs):
    """
    Task 1: Read the raw CSV file and push data to XCom.
    """
    url = "https://raw.githubusercontent.com/mwaskom/seaborn-data/master/tips.csv"
    df = pd.read_csv(url)
    kwargs['ti'].xcom_push(key="raw_data", value=df.to_json())
    print("Read CSV completed.")

def transform_data(**kwargs):
    """
    Task 2: Transform the data (filter total_bill > 20) and push transformed data to XCom.
    """
    raw_json = kwargs['ti'].xcom_pull(key="raw_data", task_ids="read_csv")
    df = pd.read_json(raw_json)
    df = df[df["total_bill"] > 20]  # Example transformation
    kwargs['ti'].xcom_push(key="transformed_data", value=df.to_json())
    print("Data transformation completed.")

def save_to_postgres(**kwargs):
    transformed_json = kwargs['ti'].xcom_pull(key="transformed_data", task_ids="transform_data")
    df = pd.read_json(transformed_json)

    conn = psycopg2.connect(
        host="localhost",
        dbname="camps_db",
        user="postgres",
        password="Altair963*",
        port="5432"
    )
    cur = conn.cursor()

    table_name = "transformed_datas"
    columns = df.columns
    column_defs = ", ".join([f'"{col}" TEXT' for col in columns])

    cur.execute(sql.SQL(f'DROP TABLE IF EXISTS "{table_name}"'))
    cur.execute(sql.SQL(f'CREATE TABLE "{table_name}" ({column_defs})'))

    query = f'INSERT INTO "{table_name}" VALUES ({", ".join(["%s"]*len(columns))})'
    for row in df.itertuples(index=False, name=None):
        cur.execute(query, row)

    conn.commit()
    cur.close()
    conn.close()
    print(f"{len(df)} rows inserted into PostgreSQL table '{table_name}'.")

# -----------------------------
# DAG definition
# -----------------------------
with DAG(
    dag_id="scrapping_web",
    default_args=default_args,
    description="ETL: Read CSV → Transform → Save to PostgreSQL → Save for Streamlit",
    schedule="@daily",
    start_date=datetime(2025, 9, 12),
    catchup=False,
) as dag:

    t1 = PythonOperator(
        task_id="read_csv",
        python_callable=read_csv,
    )

    t2 = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data,
    )

    t3 = PythonOperator(
        task_id="save_to_postgres",
        python_callable=save_to_postgres,
    )



    # Task dependencies
    t1 >> t2 >> t3 
