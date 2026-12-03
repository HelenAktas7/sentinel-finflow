import os
import subprocess
import sys
from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

PROJECT_ROOT = "/opt/airflow/project"
DBT_PROJECT = f"{PROJECT_ROOT}/sentinel_finflow_dbt"


@dag(
    dag_id="sentinel_minio_bigquery_dbt",
    schedule="@hourly",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["sentinel", "minio", "bigquery", "dbt"],
)
def sentinel_minio_bigquery_dbt():

    @task
    def load_minio_to_bigquery():
        subprocess.run(
            [
                sys.executable,
                f"{PROJECT_ROOT}/src/ingestion/minio_to_bigquery.py",
            ],
            cwd=PROJECT_ROOT,
            check=True,
        )

    @task
    def run_dbt_build():
        env = os.environ.copy()
        env["DBT_ENGINE_MANAGE_STATE"] = "0"

        subprocess.run(
            [
                "dbt",
                "build",
                "--project-dir",
                DBT_PROJECT,
                "--select",
                "stg_transactions",
                "stg_fraud_alerts",
                "clean_transactions",
                "suspicious_transactions",
            ],
            cwd=PROJECT_ROOT,
            env=env,
            check=True,
        )

    load_minio_to_bigquery() >> run_dbt_build()


sentinel_minio_bigquery_dbt()