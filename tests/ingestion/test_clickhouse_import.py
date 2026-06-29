from __future__ import annotations

import inspect

from cdp.ingestion import clickhouse


def test_public_api_exists():
    for fn in ("get_client", "apply_ddl", "drop_partition", "truncate", "run", "fetch"):
        assert callable(getattr(clickhouse, fn))


def test_drop_partition_signature():
    params = list(inspect.signature(clickhouse.drop_partition).parameters)
    assert params == ["client", "table", "ds"]
