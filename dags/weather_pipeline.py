from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import os

DAGS_FOLDER = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(DAGS_FOLDER)
VENV_PYTHON = os.path.join(PROJECT_ROOT, ".venv", "bin", "python")

default_args = {
    'owner': 'shalini',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'weather_ingestion_pipeline',
    default_args=default_args,
    description='A simple pipeline to ingest weather data daily',
    schedule="54 8 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['weather', 'ingestion'],
) as dag:

    ingest_task = BashOperator(
        task_id='ingest_weather_data',
        bash_command=f'cd "{PROJECT_ROOT}" && "{VENV_PYTHON}" -m src.ingestion.fetch_data'
    )