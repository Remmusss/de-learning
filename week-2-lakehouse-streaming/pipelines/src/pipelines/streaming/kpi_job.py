from __future__ import annotations

from pyflink.table import DataTypes, EnvironmentSettings, TableEnvironment
from pyflink.table.expressions import col, lit
from pyflink.table.window import Tumble

from pipelines.common.config import Config
from pipelines.streaming.common import configure, jdbc_options, source_ddl


def sink_ddl(cfg: Config) -> str:
    return f"""
        CREATE TABLE kpi_1m (
          window_start TIMESTAMP(3),
          window_end TIMESTAMP(3),
          active_sessions BIGINT,
          add_to_cart BIGINT,
          purchases BIGINT,
          revenue DECIMAL(14, 2),
          PRIMARY KEY (window_start) NOT ENFORCED
        ) WITH ({jdbc_options(cfg, "serving.kpi_1m")})"""


def main() -> None:
    cfg = Config()
    t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    configure(t_env, "kpi_1m")
    t_env.execute_sql(source_ddl(cfg, "flink-kpi-1m"))
    t_env.execute_sql(sink_ddl(cfg))

    is_cart = col("event_type") == "add_to_cart"
    is_purchase = col("event_type") == "purchase"
    (
        t_env.from_path("clickstream")
        .window(Tumble.over(lit(1).minutes).on(col("event_ts")).alias("w"))
        .group_by(col("w"))
        .select(
            col("w").start.alias("window_start"),
            col("w").end.alias("window_end"),
            col("session_id").count.distinct.alias("active_sessions"),
            is_cart.then(lit(1), lit(0)).sum.cast(DataTypes.BIGINT()).alias("add_to_cart"),
            is_purchase.then(lit(1), lit(0)).sum.cast(DataTypes.BIGINT()).alias("purchases"),
            is_purchase.then(col("price"), lit(0.0)).sum.cast(DataTypes.DECIMAL(14, 2)).alias("revenue"),
        )
        .execute_insert("kpi_1m")
    )


if __name__ == "__main__":
    main()
