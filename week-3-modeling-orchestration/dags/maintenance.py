import os
from datetime import datetime, timedelta

from airflow.sdk import dag, task

from dags_support.spark import spark_job

OUTBOX_RETENTION_DAYS = 7


@dag(
    schedule="30 2 * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["maintenance"],
    doc_md="Iceberg compaction, manifest rewrite, snapshot expiry, and outbox cleanup in the OLTP database.",
)
def maintenance():
    spark_job("compact_lakehouse", "compact", args=["--layers", "bronze", "silver"])

    @task
    def purge_outbox() -> int:
        import psycopg

        dsn = os.environ.get("ECOM_SERVING_DSN", "postgresql://shop:shop@postgres:5432/shop")
        with psycopg.connect(dsn) as conn, conn.cursor() as cur:
            cur.execute(
                "DELETE FROM outbox WHERE created_at < now() - make_interval(days => %s)",
                (OUTBOX_RETENTION_DAYS,),
            )
            return cur.rowcount

    purge_outbox()


maintenance()
