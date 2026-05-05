"""
dag.py
------
Airflow DAG: NGO Operations ETL Pipeline

Orchestrates 4 stages: Ingest → Validate → Transform → Load
with retry logic, SLA alerting, and task-level failure handling.

Copy this file to your Airflow DAGs folder:
    cp src/dag.py ~/airflow/dags/ngo_pipeline_dag.py
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.email import send_email

# ── Import pipeline stage functions ──────────────────────────────────────────
import sys
import os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from ingest    import run_ingest
from validate  import run_validation
from transform import run_transform
from load      import run_load

import pandas as pd

# ── Config ────────────────────────────────────────────────────────────────────
SOURCE_FILE    = "data/sample/sample_input.csv"
OUTPUT_BLOB    = "ngo_operations_latest.csv"
LOCAL_WORK_DIR = "/tmp/ngo_pipeline"

# ── Alert callback ─────────────────────────────────────────────────────────────
def on_failure_callback(context):
    """Send an email alert when any task fails."""
    task_id  = context["task_instance"].task_id
    dag_id   = context["dag"].dag_id
    exec_dt  = context["execution_date"]
    subject  = f"[Airflow FAILED] {dag_id} — {task_id}"
    body     = f"Task <b>{task_id}</b> in DAG <b>{dag_id}</b> failed at {exec_dt}."
    send_email(to="ypreethi01@gmail.com", subject=subject, html_content=body)


# ── Default args ───────────────────────────────────────────────────────────────
default_args = {
    "owner":             "preethi",
    "depends_on_past":   False,
    "email":             ["ypreethi01@gmail.com"],
    "email_on_failure":  True,
    "email_on_retry":    False,
    "retries":           3,
    "retry_delay":       timedelta(minutes=5),
    "on_failure_callback": on_failure_callback,
    "sla":               timedelta(hours=2),    # alert if pipeline exceeds 2 hrs
}

# ── DAG definition ─────────────────────────────────────────────────────────────
with DAG(
    dag_id="ngo_operations_etl_pipeline",
    default_args=default_args,
    description="ETL pipeline: ingest NGO data → validate → PySpark transform → load to ADLS",
    schedule_interval="0 6 * * *",    # run daily at 6 AM UTC
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["etl", "pyspark", "azure", "ngo"],
) as dag:

    # ── Task 1: Ingest ─────────────────────────────────────────────────────────
    def ingest_task(**kwargs):
        blob_path = run_ingest(
            source_filepath=SOURCE_FILE,
            output_filename=OUTPUT_BLOB
        )
        # Push blob path to XCom so downstream tasks can reference it
        kwargs["ti"].xcom_push(key="raw_blob_path", value=blob_path)

    task_ingest = PythonOperator(
        task_id="ingest_data",
        python_callable=ingest_task,
        provide_context=True,
    )

    # ── Task 2: Validate ───────────────────────────────────────────────────────
    def validate_task(**kwargs):
        df = pd.read_csv(SOURCE_FILE)
        run_validation(df)   # raises ValueError on failure → marks task as failed

    task_validate = PythonOperator(
        task_id="validate_data",
        python_callable=validate_task,
        provide_context=True,
    )

    # ── Task 3: Transform ──────────────────────────────────────────────────────
    def transform_task(**kwargs):
        run_transform(
            input_path=SOURCE_FILE,
            output_path=f"{LOCAL_WORK_DIR}/transformed"
        )

    task_transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_task,
        provide_context=True,
    )

    # ── Task 4: Load ───────────────────────────────────────────────────────────
    def load_task(**kwargs):
        run_load(local_output_dir=f"{LOCAL_WORK_DIR}/transformed")

    task_load = PythonOperator(
        task_id="load_to_adls",
        python_callable=load_task,
        provide_context=True,
    )

    # ── Task dependencies (linear pipeline) ───────────────────────────────────
    task_ingest >> task_validate >> task_transform >> task_load
