from datetime import datetime, timedelta

from airflow.sdk import dag

from dags_support.assets import FX_RATES
from dags_support.spark import spark_job


@dag(
    schedule="0 17 * * 1-5",
    start_date=datetime(2026, 11, 1),
    catchup=True,
    max_active_runs=3,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=10), "retry_exponential_backoff": True},
    tags=["ingestion", "fx"],
    doc_md="Daily ECB reference rates (base USD). Idempotent MERGE, so backfills and reruns are safe.",
)
def ingest_fx():
    spark_job(
        "fx_rates",
        "fx_rates",
        args=["--start", "{{ data_interval_start | ds }}", "--end", "{{ data_interval_end | ds }}"],
        outlets=[FX_RATES],
    )


ingest_fx()
