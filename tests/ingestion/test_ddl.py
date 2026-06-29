from __future__ import annotations

# These tests cover DDL *structure* (file presence, partitioning, metadata columns),
# not exact column names/types. Staging column types must stay aligned with the Spark
# casts in transforms/<source>.py by manual review whenever a transform changes —
# a type mismatch (e.g. cast("int") vs UInt32) surfaces only in the end-to-end JDBC write.
from pathlib import Path

from cdp.ingestion.config import SOURCES

DDL = Path("sql/ddl")


def test_databases_ddl_exists():
    text = (DDL / "databases.sql").read_text()
    assert "CREATE DATABASE IF NOT EXISTS raw" in text
    assert "CREATE DATABASE IF NOT EXISTS staging" in text


def test_one_raw_and_staging_file_per_source():
    for name in SOURCES:
        assert (DDL / "raw" / f"{name}.sql").exists()
        assert (DDL / "staging" / f"{name}.sql").exists()


def test_partitioned_tables_declare_event_date():
    for name, src in SOURCES.items():
        if src.partitioned:
            for layer in ("raw", "staging"):
                text = (DDL / layer / f"{name}.sql").read_text()
                assert "PARTITION BY toYYYYMMDD(event_date)" in text


def test_raw_tables_carry_metadata_columns():
    for name in SOURCES:
        text = (DDL / "raw" / f"{name}.sql").read_text()
        assert "_source_file" in text and "_batch_id" in text and "_loaded_at" in text
