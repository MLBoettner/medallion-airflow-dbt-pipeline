from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime
import os
import pandas as pd

RAW_PATH = "/home/usuario/medallion_project/data/raw"
SILVER_PATH = "/home/usuario/medallion_project/data/silver"
DBT_DIR = "/home/usuario/medallion_project/dbt_medallion"

def clean_raw(**context):
    date = context["ds"]  # Fecha YYYY-MM-DD automática de Airflow

    raw_file = f"{RAW_PATH}/{date}/orders_raw.csv"
    silver_file = f"{SILVER_PATH}/clean_{date}.csv"

    os.makedirs(SILVER_PATH, exist_ok=True)

    df = pd.read_csv(raw_file)

    # Ejemplo de limpieza
    df = df.dropna()

    df.to_csv(silver_file, index=False)

    print(f"Archivo procesado y guardado en {silver_file}")


with DAG(
    dag_id="medallion_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    catchup=False
):

    t1_clean = PythonOperator(
        task_id="clean_raw",
        python_callable=clean_raw,
    )

    t2_dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"""
        cd {DBT_DIR} &&
        dbt run --vars '{{"execution_date": "{{{{ ds }}}}"}}'
        """
    )

    t3_dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"""
        cd {DBT_DIR} &&
        dbt test --vars '{{"execution_date": "{{{{ ds }}}}"}}'
        """
    )

    t1_clean >> t2_dbt_run >> t3_dbt_test
