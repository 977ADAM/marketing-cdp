from __future__ import annotations

from cdp.ingestion import clickhouse, jdbc, readers
from cdp.ingestion.config import Source


def load_raw(src: Source, ds: str, spark, client) -> None:
    """CSV partition -> raw.<src> for date ``ds`` (drop partition, then insert)."""
    df = readers.read_partition(spark, src, ds)
    clickhouse.drop_partition(client, src.raw_table, ds)
    jdbc.write_df(df, src.raw_table, "append")
