from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("product_id"),
        F.col("name"),
        F.col("category"),
        F.col("price").cast("decimal(12,2)").alias("price"),
    ).dropDuplicates(["product_id"])
