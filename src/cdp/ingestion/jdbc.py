from __future__ import annotations

from cdp.ingestion import config

_DRIVER = "com.clickhouse.jdbc.ClickHouseDriver"


def jdbc_url(db: str) -> str:
    """ClickHouse JDBC URL for database ``db`` (host/port from config)."""
    return f"jdbc:clickhouse://{config.CH_HOST}:{config.CH_PORT}/{db}"


def _split(table: str) -> tuple[str, str]:
    db, name = table.split(".", 1)
    return db, name


def write_df(df, table: str, mode: str = "append") -> None:
    """Write a Spark DataFrame to a ClickHouse table ('db.table') via the JDBC datasource."""
    db, name = _split(table)
    (
        df.write.format("jdbc")
        .option("url", jdbc_url(db))
        .option("dbtable", name)
        .option("driver", _DRIVER)
        .option("user", config.CH_USER)
        .option("password", config.CH_PASSWORD)
        .mode(mode)
        .save()
    )


def read_table(spark, table: str, predicate: str | None = None):
    """Read a ClickHouse table ('db.table') into a Spark DataFrame, optional WHERE predicate."""
    db, name = _split(table)
    dbtable = f"(SELECT * FROM {name} WHERE {predicate}) AS sub" if predicate else name
    return (
        spark.read.format("jdbc")
        .option("url", jdbc_url(db))
        .option("dbtable", dbtable)
        .option("driver", _DRIVER)
        .option("user", config.CH_USER)
        .option("password", config.CH_PASSWORD)
        .load()
    )
