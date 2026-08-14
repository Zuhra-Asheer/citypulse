"""
transform_weather DAG
======================
Phase 3 of the CityPulse pipeline. Runs once a day and executes the
PySpark job (spark_jobs/transform_job.py, local[*] mode) that reads
staging.weather_raw via JDBC, cleans/aggregates it, and writes the
warehouse.fact_weather_hourly and warehouse.fact_weather_daily tables.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task

SPARK_JOB_PATH = "/opt/airflow/spark_jobs/transform_job.py"

default_args = {
    "owner": "citypulse",
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}


@dag(
    dag_id="transform_weather",
    description="Daily PySpark transform: staging.weather_raw -> warehouse fact tables",
    schedule="@daily",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    default_args=default_args,
    tags=["citypulse", "transform"],
)
def transform_weather():

    @task.bash
    def run_spark_transform() -> str:
        # `python` (not spark-submit) is enough here: transform_job.py
        # builds its own local[*] SparkSession, which is all Phase 3 asks
        # for ("One job (local mode)"). A non-zero exit code fails the
        # task and triggers Airflow's normal retry behaviour.
        return f"python {SPARK_JOB_PATH}"

    run_spark_transform()


transform_weather()
