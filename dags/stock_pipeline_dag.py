"""
Stock Market Mini-Batch Pipeline DAG
Runs every 5 minutes: extract -> transform -> load -> notify.
"""
import sys
from datetime import datetime, timedelta

sys.path.insert(0, "/opt/airflow/scripts")

from airflow import DAG
from airflow.operators.python import PythonOperator

from extract import fetch_market_data
from load import load_market_data
from notify import check_and_alert
from transform import transform_market_data

default_args = {
    "owner": "stock-pipeline",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="stock_market_mini_batch_pipeline",
    description=(
        "Fetches intraday stock metrics every 5 minutes, transforms, "
        "idempotently loads to Postgres, and alerts on volatility spikes."
    ),
    schedule_interval="*/5 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["stocks", "mini-batch", "portfolio-project"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract_task",
        python_callable=fetch_market_data,
    )

    transform_task = PythonOperator(
        task_id="transform_task",
        python_callable=transform_market_data,
    )

    load_task = PythonOperator(
        task_id="load_task",
        python_callable=load_market_data,
    )

    notify_task = PythonOperator(
        task_id="notify_task",
        python_callable=check_and_alert,
    )

    extract_task >> transform_task >> load_task >> notify_task
