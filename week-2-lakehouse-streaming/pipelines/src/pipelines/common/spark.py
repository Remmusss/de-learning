from __future__ import annotations

from typing import TYPE_CHECKING

from pipelines.common.config import Config

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def get_spark(app_name: str, cfg: Config) -> SparkSession:
    from pyspark.sql import SparkSession

    if not cfg.is_aws:
        return SparkSession.builder.remote(cfg.spark_remote).appName(app_name).getOrCreate()
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.type", "glue")
        .config("spark.sql.catalog.lake.warehouse", cfg.warehouse)
        .config("spark.sql.catalog.lake.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.lake.client.region", cfg.aws_region)
        .config("spark.sql.defaultCatalog", "lake")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
