from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("campaign_id"),
        F.col("subject"),
        F.col("channel"),
        F.col("send_date").cast("date").alias("send_date"),
    ).dropDuplicates(["campaign_id"])
