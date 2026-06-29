from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("order_id"),
        F.col("product_id"),
        F.col("quantity").cast("int").alias("quantity"),
        F.col("price").cast("decimal(12,2)").alias("price"),
        F.col("event_date").cast("date").alias("event_date"),
    ).dropDuplicates(["order_id", "product_id"])
