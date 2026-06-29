from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F


def blank_to_null(name: str) -> Column:
    """Empty / whitespace-only string -> NULL; everything else unchanged."""
    col = F.col(name)
    return F.when(F.trim(col) == "", None).otherwise(col)
