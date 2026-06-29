from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import clickhouse_connect

from cdp.ingestion import config


def get_client():
    """Return a clickhouse-connect client (no fixed database — tables are fully qualified)."""
    return clickhouse_connect.get_client(
        host=config.CH_HOST,
        port=config.CH_PORT,
        username=config.CH_USER,
        password=config.CH_PASSWORD,
    )


def _statements(sql: str) -> Iterator[str]:
    # Splits on ``;``; assumes DDL with no semicolons embedded in string literals.
    for stmt in sql.split(";"):
        stmt = stmt.strip()
        if stmt:
            yield stmt


def apply_ddl(client, ddl_path: Path) -> None:
    """Execute every ``;``-separated statement in a .sql file or every .sql file in a dir."""
    ddl_path = Path(ddl_path)
    files = sorted(ddl_path.glob("*.sql")) if ddl_path.is_dir() else [ddl_path]
    for f in files:
        for stmt in _statements(f.read_text()):
            client.command(stmt)


def drop_partition(client, table: str, ds: str) -> None:
    """Idempotently drop the partition for date ``ds`` ('YYYY-MM-DD'); partition id = YYYYMMDD."""
    partition = ds.replace("-", "")
    client.command(f"ALTER TABLE {table} DROP PARTITION {partition}")


def truncate(client, table: str) -> None:
    """Empty a table, no-op if it does not exist (used to reload snapshot sources)."""
    client.command(f"TRUNCATE TABLE IF EXISTS {table}")


def run(client, sql: str) -> None:
    """Execute a statement that returns no rows (DDL, ALTER, etc.)."""
    client.command(sql)


def fetch(client, sql: str) -> list:
    """Run a query and return its result rows (used by data-quality checks)."""
    return client.query(sql).result_rows
