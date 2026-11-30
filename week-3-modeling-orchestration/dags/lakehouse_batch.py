from datetime import datetime, timedelta

from airflow.sdk import dag

from dags_support.assets import SILVER
from dags_support.spark import ENV, spark_job

SOURCE_TABLES = ["customers", "addresses", "categories", "products", "inventory", "orders", "order_items", "payments"]


@dag(
    schedule="*/30 * * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=45),
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["lakehouse", "bronze", "silver"],
    doc_md="Bronze ingestion (CDC + clickstream) then silver MERGE with write-audit-publish per table.",
)
def lakehouse_batch():
    cdc = spark_job("cdc_to_bronze", "cdc_to_bronze")
    silver_tables = [spark_job(f"silver_{t}", "silver_cdc", args=["--table", t]) for t in SOURCE_TABLES]
    clickstream = spark_job("silver_clickstream", "silver_clickstream", outlets=[SILVER])

    cdc >> silver_tables >> clickstream
    if ENV == "local":
        spark_job("stream_to_bronze", "stream_to_bronze") >> clickstream


lakehouse_batch()
