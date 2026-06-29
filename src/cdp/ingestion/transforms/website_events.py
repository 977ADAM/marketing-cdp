from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from cdp.ingestion.transforms._common import blank_to_null


def transform(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("event_id"),
        F.col("anonymous_id"),
        F.col("device_id"),
        F.col("session_id"),
        F.col("event_type"),
        blank_to_null("product_id").alias("product_id"),
        F.col("timestamp").cast("timestamp").alias("timestamp"),
        F.col("utm_source"),
        F.col("utm_medium"),
        F.col("utm_campaign"),
        blank_to_null("email").alias("email"),
        F.col("event_date").cast("date").alias("event_date"),
    ).dropDuplicates(["event_id"])
