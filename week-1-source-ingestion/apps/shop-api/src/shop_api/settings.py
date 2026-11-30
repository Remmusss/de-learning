from decimal import Decimal
from enum import StrEnum
from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import URL


class Env(StrEnum):
    LOCAL = "local"
    AWS = "aws"


FX_FROM_USD: dict[str, Decimal] = {
    "USD": Decimal("1"),
    "EUR": Decimal("0.92"),
    "GBP": Decimal("0.79"),
    "SGD": Decimal("1.34"),
    "JPY": Decimal("151"),
    "THB": Decimal("35.5"),
}

COUNTRY_CURRENCY: dict[str, str] = {
    "US": "USD",
    "DE": "EUR",
    "FR": "EUR",
    "GB": "GBP",
    "SG": "SGD",
    "JP": "JPY",
    "TH": "THB",
}


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="ECOM_", env_file=".env", extra="ignore")

    env: Env = Env.LOCAL
    project: str = "ecom-dp"
    database_url: str | None = None
    db_host: str = "localhost"
    db_port: int = 5432
    db_name: str = "shop"
    db_user: str = "shop"
    db_password: str = "shop"
    redis_url: str | None = None
    kafka_bootstrap: str = "localhost:29092"
    schema_registry_url: str = "http://localhost:8081"
    clickstream_stream: str = "shop.clickstream.v1"
    clickstream_dlq: str = "shop.clickstream.dlq"
    contracts_dir: Path = Path("contracts")
    aws_region: str = "ap-southeast-1"
    trino_host: str = "localhost"
    trino_port: int = 8080
    trino_catalog: str = "lake"
    marts_schema: str = "marts"
    athena_workgroup: str = "ecom-dp"
    athena_database: str = "ecom_dp_marts"
    realtime_table: str = "ecom-dp-realtime-kpi"
    cors_origins: list[str] = ["http://localhost:5173"]
    api_prefix: str = ""

    @property
    def sqlalchemy_url(self) -> str | URL:
        if self.database_url:
            return self.database_url
        return URL.create(
            "postgresql+psycopg",
            username=self.db_user,
            password=self.db_password,
            host=self.db_host,
            port=self.db_port,
            database=self.db_name,
        )

    def contract(self, name: str) -> str:
        return (self.contracts_dir / f"{name}.avsc").read_text(encoding="utf-8")


@lru_cache
def get_settings() -> Settings:
    return Settings()
