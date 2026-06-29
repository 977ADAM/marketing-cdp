from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("email"),   # dirty value preserved for identity resolution (#3)
        F.col("campaign_id"),
        F.col("event_type"),
        F.col("timestamp").cast("timestamp").alias("timestamp"),
        F.col("event_date").cast("date").alias("event_date"),
    ).dropDuplicates(["email", "campaign_id", "event_type", "timestamp"])
