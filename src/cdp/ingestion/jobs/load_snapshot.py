from __future__ import annotations

from cdp.ingestion import clickhouse, jdbc, readers
from cdp.ingestion.config import Source


def load_snapshot(src: Source, spark, client) -> None:
    """Snapshot CSV -> raw.<src> -> transform -> staging.<src>, both via truncate + reload."""
    raw_df = readers.read_snapshot(spark, src)
    clickhouse.truncate(client, src.raw_table)
    jdbc.write_df(raw_df, src.raw_table, "append")

    reloaded = jdbc.read_table(spark, src.raw_table)
    stg_df = src.transform(reloaded)
    clickhouse.truncate(client, src.staging_table)
    jdbc.write_df(stg_df, src.staging_table, "append")
