from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


class DataQualityError(RuntimeError):
    pass


@dataclass(frozen=True)
class Check:
    name: str
    failing_rows_sql: str
    tolerance: int = 0


def not_null(*columns: str) -> Check:
    predicate = " OR ".join(f"{c} IS NULL" for c in columns)
    return Check(f"not_null({', '.join(columns)})", f"SUM(CASE WHEN {predicate} THEN 1 ELSE 0 END)")


def unique(*columns: str) -> Check:
    cols = ", ".join(columns)
    return Check(f"unique({cols})", f"COUNT(*) - COUNT(DISTINCT struct({cols}))")


def accepted_values(column: str, values: list[str]) -> Check:
    quoted = ", ".join(f"'{v}'" for v in values)
    return Check(
        f"accepted_values({column})",
        f"SUM(CASE WHEN {column} IS NOT NULL AND {column} NOT IN ({quoted}) THEN 1 ELSE 0 END)",
    )


def expression(name: str, predicate: str, tolerance: int = 0) -> Check:
    return Check(name, f"SUM(CASE WHEN NOT ({predicate}) THEN 1 ELSE 0 END)", tolerance)


def min_rows(n: int) -> Check:
    return Check(f"min_rows({n})", f"GREATEST({n} - COUNT(*), 0)")


def build_query(relation: str, checks: list[Check], where: str | None = None) -> str:
    selects = ", ".join(f"COALESCE({c.failing_rows_sql}, 0) AS c{i}" for i, c in enumerate(checks))
    filter_sql = f" WHERE {where}" if where else ""
    return f"SELECT {selects} FROM {relation}{filter_sql}"


def run_checks(spark: SparkSession, relation: str, checks: list[Check], where: str | None = None) -> dict[str, int]:
    row = spark.sql(build_query(relation, checks, where)).collect()[0]
    results = {check.name: int(row[f"c{i}"]) for i, check in enumerate(checks)}
    failures = {c.name: results[c.name] for c in checks if results[c.name] > c.tolerance}
    if failures:
        raise DataQualityError(f"{relation}: {failures}")
    return results
