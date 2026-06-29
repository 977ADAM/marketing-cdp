from __future__ import annotations

from collections.abc import Iterable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class DataQualityError(Exception):
    """Raised when a staging data-quality invariant is violated."""


def check_row_count_positive(df: DataFrame, label: str) -> None:
    if df.count() == 0:
        raise DataQualityError(f"{label}: expected rows but found 0")


def check_unique_key(df: DataFrame, key: list[str], label: str) -> None:
    total = df.count()
    distinct = df.select(*key).distinct().count()
    if total != distinct:
        raise DataQualityError(
            f"{label}: {total - distinct} duplicate rows for key {key}"
        )


def check_no_negative(df: DataFrame, col: str, label: str) -> None:
    bad = df.filter(F.col(col) < 0).count()
    if bad:
        raise DataQualityError(f"{label}: {bad} rows with negative {col}")


def check_values_in(df: DataFrame, col: str, allowed: Iterable, label: str) -> None:
    allowed_list = list(allowed)  # materialize once: ``allowed`` may be a one-shot iterator
    bad = df.filter(~F.col(col).isin(allowed_list)).count()
    if bad:
        raise DataQualityError(f"{label}: {bad} rows with {col} outside {set(allowed_list)}")


def check_subset(
    child: DataFrame, child_col: str, parent: DataFrame, parent_col: str, label: str
) -> None:
    orphans = (
        child.select(F.col(child_col).alias("k")).filter(F.col("k").isNotNull())
        .join(parent.select(F.col(parent_col).alias("k")), "k", "left_anti")
        .count()
    )
    if orphans:
        raise DataQualityError(f"{label}: {orphans} {child_col} values not in {parent_col}")
