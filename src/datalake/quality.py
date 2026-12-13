"""Data quality gates run between layers.

Every check raises `DataQualityError` with an explicit message: the Spark job
exits with a non-zero code, the Airflow task fails, and nothing bad is
propagated to the next layer.
"""
from __future__ import annotations

import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

log = logging.getLogger(__name__)


class DataQualityError(Exception):
    pass


class QualityReport:
    def __init__(self, dataset: str):
        self.dataset = dataset
        self.passed: list[str] = []

    def _ok(self, msg: str) -> None:
        self.passed.append(msg)
        log.info("[DQ][%s] OK  %s", self.dataset, msg)

    def _fail(self, msg: str) -> None:
        log.error("[DQ][%s] KO  %s", self.dataset, msg)
        raise DataQualityError(f"[{self.dataset}] {msg}")

    def not_empty(self, df: DataFrame, min_rows: int = 1) -> int:
        n = df.count()
        if n < min_rows:
            self._fail(f"expected at least {min_rows} rows, got {n}")
        self._ok(f"row count = {n}")
        return n

    def not_null(self, df: DataFrame, columns: list[str]) -> None:
        aggs = [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in columns]
        nulls = df.agg(*aggs).first().asDict()
        bad = {c: n for c, n in nulls.items() if n}
        if bad:
            self._fail(f"null values found: {bad}")
        self._ok(f"no nulls in {columns}")

    def unique(self, df: DataFrame, keys: list[str]) -> None:
        dup = df.groupBy(*keys).count().filter("count > 1").count()
        if dup:
            self._fail(f"{dup} duplicated keys on {keys}")
        self._ok(f"unique on {keys}")

    def in_range(self, df: DataFrame, column: str, lo=None, hi=None) -> None:
        cond = F.lit(False)
        if lo is not None:
            cond = cond | (F.col(column) < lo)
        if hi is not None:
            cond = cond | (F.col(column) > hi)
        bad = df.filter(cond).count()
        if bad:
            self._fail(f"{bad} rows with {column} outside [{lo}, {hi}]")
        self._ok(f"{column} within [{lo}, {hi}]")

    def min_ratio(self, df: DataFrame, condition, ratio: float, label: str) -> None:
        total = df.count()
        good = df.filter(condition).count()
        r = good / total if total else 0.0
        if r < ratio:
            self._fail(f"{label}: {r:.1%} < required {ratio:.0%}")
        self._ok(f"{label}: {r:.1%}")
