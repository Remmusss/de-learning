from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    return os.environ.get(f"ECOM_{name}", default)


@dataclass(frozen=True)
class Config:
    env: str = field(default_factory=lambda: _env("ENV", "local"))
    project: str = field(default_factory=lambda: _env("PROJECT", "ecom-dp"))
    aws_region: str = field(default_factory=lambda: _env("AWS_REGION", "ap-southeast-1"))
    spark_remote: str = field(default_factory=lambda: _env("SPARK_REMOTE", "sc://localhost:15002"))
    kafka_bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "localhost:29092"))
    schema_registry_url: str = field(default_factory=lambda: _env("SCHEMA_REGISTRY_URL", "http://localhost:8081"))
    warehouse: str = field(default_factory=lambda: _env("WAREHOUSE", "s3://lakehouse/warehouse"))
    landing_uri: str = field(default_factory=lambda: _env("LANDING_URI", "s3://landing"))
    checkpoint_root: str = field(default_factory=lambda: _env("CHECKPOINT_ROOT", "/opt/spark/checkpoints"))
    serving_jdbc_url: str = field(
        default_factory=lambda: _env("SERVING_JDBC_URL", "jdbc:postgresql://localhost:5432/shop")
    )
    serving_user: str = field(default_factory=lambda: _env("SERVING_USER", "shop"))
    serving_password: str = field(default_factory=lambda: _env("SERVING_PASSWORD", "shop"))

    @property
    def is_aws(self) -> bool:
        return self.env == "aws"

    def ns(self, layer: str) -> str:
        if self.is_aws:
            return f"{self.project.replace('-', '_')}_{layer}"
        return layer

    def table(self, layer: str, name: str) -> str:
        return f"lake.{self.ns(layer)}.{name}"
