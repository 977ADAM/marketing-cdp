from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from cdp.ingestion.transforms._common import blank_to_null


def transform(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("lead_id"),
        blank_to_null("email").alias("email"),
        blank_to_null("phone").alias("phone"),
        F.col("first_name"),
        F.col("last_name"),
        F.col("status"),
        F.col("created_date").cast("date").alias("created_date"),
    ).dropDuplicates(["lead_id"])
