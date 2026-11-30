import os
import sys
from datetime import datetime, timedelta

from airflow import DAG

try:  # Airflow 3
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2
    from airflow.operators.python import PythonOperator

# Project path as WSL sees your Windows folder
PROJECT_DIR = "/mnt/c/Users/22cst/OneDrive/Desktop/banking_pipeline/banking_pipeline"
sys.path.insert(0, PROJECT_DIR)


def _set_db_host():
    """Use DB_HOST if set, otherwise the Windows host IP as seen from WSL."""
    if not os.getenv("DB_HOST"):
        with open("/etc/resolv.conf") as f:
            for line in f:
                if line.startswith("nameserver"):
                    os.environ["DB_HOST"] = line.split()[1]
                    break


def _prepare():
    os.chdir(PROJECT_DIR)  # our scripts use relative paths like data/landing
    _set_db_host()


def task_generate(run_date):
    _prepare()
    from scripts.generate_data import generate
    generate(run_date)


def task_load_staging(run_date):
    _prepare()
    from scripts.load_staging import load_staging
    load_staging(run_date)


def task_transform(run_date):
    _prepare()
    from scripts.transform import transform
    transform(run_date)


def task_quality(run_date):
    _prepare()
    from scripts.data_quality import run_checks
    run_checks(run_date)


def task_reports():
    _prepare()
    from sqlalchemy import create_engine, text
    from config.db_config import get_connection_string
    with open(os.path.join(PROJECT_DIR, "sql", "03_create_reports.sql")) as f:
        sql = f.read()
    engine = create_engine(get_connection_string())
    with engine.begin() as conn:
        conn.execute(text(sql))
    print("Reporting views refreshed")


default_args = {
    "owner": "you",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="banking_etl_pipeline",
    default_args=default_args,
    start_date=datetime(2026, 11, 30),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["banking", "etl"],
) as dag:

    generate = PythonOperator(
        task_id="generate_data",
        python_callable=task_generate,
        op_kwargs={"run_date": "{{ ds }}"},
    )
    load_staging = PythonOperator(
        task_id="load_staging",
        python_callable=task_load_staging,
        op_kwargs={"run_date": "{{ ds }}"},
    )
    transform = PythonOperator(
        task_id="transform",
        python_callable=task_transform,
        op_kwargs={"run_date": "{{ ds }}"},
    )
    quality = PythonOperator(
        task_id="data_quality_check",
        python_callable=task_quality,
        op_kwargs={"run_date": "{{ ds }}"},
    )
    reports = PythonOperator(task_id="build_reports", python_callable=task_reports)

    generate >> load_staging >> transform >> quality >> reports