"""
Airflow DAG: Daily BTC pipeline orchestration.

Schedule: Daily at 01:00 UTC
Flow: ingest → transform (Spark) → [dashboard auto-refreshes from Redshift]
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

default_args = {
    "owner": "data-eng",
    "depends_on_past": False,
    "email_on_failure": True,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="btc_daily_pipeline",
    default_args=default_args,
    description="Ingest BTC data from CoinGecko, transform with Spark, load to Redshift",
    schedule_interval="0 1 * * *",  # daily at 01:00 UTC
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["btc", "crypto", "pipeline"],
) as dag:

    ingest_task = PythonOperator(
        task_id="ingest_btc_data",
        python_callable=lambda: __import__("ingest").run(),
    )

    transform_task = SparkSubmitOperator(
        task_id="transform_btc_data",
        application="/opt/airflow/dags/btc-pipeline/transform.py",
        conn_id="spark_default",
        packages=(
            "io.github.spark-redshift-community:spark-redshift_2.12:6.2.0-spark_3.5,"
            "org.apache.hadoop:hadoop-aws:3.3.4"
        ),
        verbose=False,
    )

    ingest_task >> transform_task
