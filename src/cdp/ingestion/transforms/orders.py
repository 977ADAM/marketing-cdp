from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from cdp.ingestion.transforms._common import blank_to_null


def transform(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("order_id"),
        blank_to_null("user_id").alias("user_id"),
        F.col("email"),   # dirty value preserved for identity resolution (#3)
        F.col("phone"),   # dirty value preserved for identity resolution (#3)
        F.col("amount").cast("decimal(12,2)").alias("amount"),
        F.col("status"),
        F.col("order_date").cast("date").alias("order_date"),
        F.col("event_date").cast("date").alias("event_date"),
    ).dropDuplicates(["order_id"])
