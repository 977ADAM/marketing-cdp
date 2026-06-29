from __future__ import annotations

import csv

from cdp.ingestion import config, readers
from cdp.ingestion.config import Source


def _write_csv(path, header, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerows(rows)


def test_read_snapshot_adds_metadata_and_keeps_strings(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA_RAW", tmp_path)
    _write_csv(tmp_path / "users" / "users.csv", ["true_user_id", "email"], [["U1", "a@x.com"]])
    src = Source("users", False, ("true_user_id",), "users/users.csv", lambda df: df)

    df = readers.read_snapshot(spark, src)
    row = df.collect()[0]
    assert row["true_user_id"] == "U1"
    assert row["_source_file"].endswith("users/users.csv")
    assert row["_batch_id"] == "users-full"
    assert dict(df.dtypes)["true_user_id"] == "string"


def test_read_empty_field_becomes_empty_string_not_null(spark, tmp_path, monkeypatch):
    # Raw tables are non-nullable String; ClickHouse rejects NULL into them, so the
    # reader must land empty CSV fields as "" (not NULL, which is Spark's CSV default).
    monkeypatch.setattr(config, "DATA_RAW", tmp_path)
    _write_csv(tmp_path / "orders" / "orders.csv", ["order_id", "user_id"], [["O1", ""]])
    src = Source("orders", False, ("order_id",), "orders/orders.csv", lambda df: df)

    row = readers.read_snapshot(spark, src).collect()[0]
    assert row["user_id"] == ""


def test_read_partition_adds_event_date(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA_RAW", tmp_path)
    path = tmp_path / "website_events" / "events_2025-06-17.csv"
    _write_csv(path, ["event_id"], [["E1"], ["E2"]])
    src = Source("website_events", True, ("event_id",), "website_events/events_{date}.csv", lambda df: df)

    df = readers.read_partition(spark, src, "2025-06-17")
    rows = df.collect()
    assert len(rows) == 2
    assert str(rows[0]["event_date"]) == "2025-06-17"
    assert rows[0]["_batch_id"] == "website_events-2025-06-17"
    assert dict(df.dtypes)["event_date"] == "date"
