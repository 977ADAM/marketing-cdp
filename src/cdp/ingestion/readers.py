from __future__ import annotations

from pyspark.sql import functions as F

from cdp.ingestion import config
from cdp.ingestion.config import Source


def _read_csv(spark, path):
    # header=True, inferSchema off (default) -> every column read as String.
    return spark.read.option("header", True).csv(str(path))


def read_snapshot(spark, src: Source):
    path = config.source_file(src)
    df = _read_csv(spark, path)
    return df.withColumn("_source_file", F.lit(str(path))).withColumn(
        "_batch_id", F.lit(f"{src.name}-full")
    )


def read_partition(spark, src: Source, ds: str):
    path = config.source_file(src, ds)
    df = _read_csv(spark, path)
    return (
        df.withColumn("event_date", F.lit(ds).cast("date"))
        .withColumn("_source_file", F.lit(str(path)))
        .withColumn("_batch_id", F.lit(f"{src.name}-{ds}"))
    )
