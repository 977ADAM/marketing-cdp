from __future__ import annotations

from cdp.ingestion import clickhouse, jdbc
from cdp.ingestion.config import Source


def load_staging(src: Source, ds: str, spark, client) -> None:
    """raw.<src> (date ``ds``) -> transform -> staging.<src> (drop partition, then insert)."""
    raw_df = jdbc.read_table(spark, src.raw_table, predicate=f"event_date = '{ds}'")
    stg_df = src.transform(raw_df)
    clickhouse.drop_partition(client, src.staging_table, ds)
    jdbc.write_df(stg_df, src.staging_table, "append")
