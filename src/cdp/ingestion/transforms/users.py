from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from cdp.ingestion.transforms._common import blank_to_null


def transform(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("true_user_id"),
        F.col("first_name"),
        F.col("last_name"),
        blank_to_null("email").alias("email"),
        blank_to_null("phone").alias("phone"),
        F.col("registration_date").cast("date").alias("registration_date"),
        F.col("channel"),
        F.col("city"),
        F.col("archetype"),
    ).dropDuplicates(["true_user_id"])
