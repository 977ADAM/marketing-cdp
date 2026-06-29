from __future__ import annotations

from cdp.ingestion import jdbc


def test_jdbc_url_uses_config():
    url = jdbc.jdbc_url("raw")
    assert url.startswith("jdbc:clickhouse://")
    assert url.endswith("/raw")


def test_write_and_read_callable():
    assert callable(jdbc.write_df)
    assert callable(jdbc.read_table)
