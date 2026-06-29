from __future__ import annotations

from cdp.ingestion import clickhouse, config, jdbc, readers
from cdp.ingestion.config import Source


def load_raw(src: Source, ds: str, spark, client) -> None:
    """CSV partition -> raw.<src> for date ``ds`` (drop partition, then insert).

    Partitioned sources can be sparse (e.g. email_events only on campaign-send
    dates); if there is no file for ``ds`` there is nothing to load, so skip.
    """
    if not config.source_file(src, ds).exists():
        return
    df = readers.read_partition(spark, src, ds)
    clickhouse.drop_partition(client, src.raw_table, ds)
    jdbc.write_df(df, src.raw_table, "append")
