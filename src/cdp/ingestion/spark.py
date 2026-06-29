from __future__ import annotations

from cdp.ingestion import config


def build_spark_session(app_name: str = "cdp-ingestion"):
    """Local-mode SparkSession with the clickhouse-jdbc driver jar attached."""
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.jars", str(config.CLICKHOUSE_JDBC_JAR))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
