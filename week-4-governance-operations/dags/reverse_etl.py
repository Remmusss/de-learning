from datetime import datetime, timedelta

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import dag

from dags_support.assets import MARTS


def sync_segments() -> None:
    from activation.segments_to_postgres import main

    main([])


@dag(
    schedule=[MARTS],
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["reverse-etl", "serving"],
    doc_md="Pushes RFM segments and recommendations from the marts back into the shop database.",
)
def reverse_etl():
    PythonOperator(task_id="segments_to_postgres", python_callable=sync_segments)


reverse_etl()
