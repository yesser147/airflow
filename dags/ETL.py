import datetime
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
import psycopg2

INPUT_FILE = "/opt/airflow/dags/exemple.csv"
OUTPUT_FILE = "/opt/airflow/dags/output.csv"

def extract(**kwargs):
    df = pd.read_csv(INPUT_FILE)
    print("Data extracted:")
    print(df.head())
    kwargs['ti'].xcom_push(key='extracted_file', value=INPUT_FILE)

def transform(**kwargs):
    ti = kwargs['ti']
    file_path = ti.xcom_pull(task_ids='extract', key='extracted_file')
    df = pd.read_csv(file_path)
    df_transformed = df.select_dtypes(include='number')
    print("Data transformed:")
    print(df_transformed.head())
    df_transformed.to_csv("/opt/airflow/dags/transformed.csv", index=False)
    ti.xcom_push(key='transformed_file', value="/opt/airflow/dags/transformed.csv")
PG_HOST = "host.docker.internal"  # the service name from docker-compose.yml
PG_DB = "camps_db"
PG_USER = "postgres"
PG_PASSWORD = "Altair963*"
PG_PORT = 5432
TABLE_NAME = "etl_table"
def load(**kwargs):
    ti = kwargs['ti']
    transformed_file = ti.xcom_pull(task_ids='transform', key='transformed_file')
    df = pd.read_csv(transformed_file)

    conn = psycopg2.connect(
        host=PG_HOST,
        database=PG_DB,
        user=PG_USER,
        password=PG_PASSWORD,
        port=PG_PORT
    )
    cur = conn.cursor()

    # Create table if not exists (all TEXT for safety)
    cols = ", ".join([f"{col} TEXT" for col in df.columns])
    cur.execute(f"CREATE TABLE IF NOT EXISTS {TABLE_NAME} ({cols});")

    # Insert data using parameterized query
    for _, row in df.iterrows():
        query = f"INSERT INTO {TABLE_NAME} ({', '.join(df.columns)}) VALUES ({', '.join(['%s']*len(df.columns))})"
        cur.execute(query, tuple(row))

    conn.commit()
    cur.close()
    conn.close()
    print(f"Data loaded into PostgreSQL table '{TABLE_NAME}' successfully.")

with DAG(
    dag_id="etl_csv_dag",
    start_date=datetime.datetime(2025, 9, 9),
    schedule="@daily",
    catchup=False
):
    task_extract = PythonOperator(
        task_id="extract",
        python_callable=extract
    )

    task_transform = PythonOperator(
        task_id="transform",
        python_callable=transform
    )

    task_load = PythonOperator(
        task_id="load",
        python_callable=load
    )

    task_extract >> task_transform >> task_load
