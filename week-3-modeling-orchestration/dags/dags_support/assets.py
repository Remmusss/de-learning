from airflow.sdk import Asset

FX_RATES = Asset("iceberg://lake/bronze/fx_rates")
SILVER = Asset("iceberg://lake/silver")
MARTS = Asset("iceberg://lake/marts")
