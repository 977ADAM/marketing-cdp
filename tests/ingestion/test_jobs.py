from __future__ import annotations

from cdp.ingestion import clickhouse, config, jdbc, readers
from cdp.ingestion.config import Source
from cdp.ingestion.jobs import load_raw, load_staging, load_snapshot

SENTINEL = object()


def _src(partitioned=True):
    return Source("website_events", partitioned, ("event_id",),
                  "website_events/events_{date}.csv", lambda df: ("transformed", df))


def test_load_raw_drops_partition_before_write(monkeypatch, tmp_path):
    calls = []
    present = tmp_path / "events.csv"
    present.write_text("event_id\nE1\n")
    monkeypatch.setattr(config, "source_file", lambda src, ds=None: present)
    monkeypatch.setattr(readers, "read_partition", lambda spark, src, ds: SENTINEL)
    monkeypatch.setattr(clickhouse, "drop_partition", lambda c, t, ds: calls.append(("drop", t, ds)))
    monkeypatch.setattr(jdbc, "write_df", lambda df, t, mode="append": calls.append(("write", t, df)))

    load_raw.load_raw(_src(), "2025-06-17", spark=None, client=None)

    assert calls == [
        ("drop", "raw.website_events", "2025-06-17"),
        ("write", "raw.website_events", SENTINEL),
    ]


def test_load_raw_skips_when_partition_file_missing(monkeypatch, tmp_path):
    calls = []
    missing = tmp_path / "nope.csv"
    monkeypatch.setattr(config, "source_file", lambda src, ds=None: missing)
    monkeypatch.setattr(clickhouse, "drop_partition", lambda c, t, ds: calls.append(("drop", t, ds)))
    monkeypatch.setattr(jdbc, "write_df", lambda df, t, mode="append": calls.append(("write", t, df)))

    load_raw.load_raw(_src(), "2025-06-17", spark=None, client=None)

    assert calls == []  # sparse source with no file for this date -> nothing dropped or written


def test_load_staging_reads_raw_transforms_then_writes(monkeypatch):
    calls = []
    monkeypatch.setattr(jdbc, "read_table",
                        lambda spark, table, predicate=None: calls.append(("read", table, predicate)) or SENTINEL)
    monkeypatch.setattr(clickhouse, "drop_partition", lambda c, t, ds: calls.append(("drop", t, ds)))
    monkeypatch.setattr(jdbc, "write_df", lambda df, t, mode="append": calls.append(("write", t, df)))

    load_staging.load_staging(_src(), "2025-06-17", spark=None, client=None)

    assert calls == [
        ("read", "raw.website_events", "event_date = '2025-06-17'"),
        ("drop", "staging.website_events", "2025-06-17"),
        ("write", "staging.website_events", ("transformed", SENTINEL)),
    ]


def test_load_snapshot_truncates_both_layers(monkeypatch):
    raw_df = object()       # what read_snapshot yields -> written verbatim to raw
    reloaded = object()     # what read_table yields when raw is reloaded
    calls = []
    monkeypatch.setattr(readers, "read_snapshot", lambda spark, src: raw_df)
    monkeypatch.setattr(jdbc, "read_table", lambda spark, table, predicate=None: reloaded)
    monkeypatch.setattr(clickhouse, "truncate", lambda c, t: calls.append(("truncate", t)))
    monkeypatch.setattr(jdbc, "write_df", lambda df, t, mode="append": calls.append(("write", t, df)))

    load_snapshot.load_snapshot(_src(partitioned=False), spark=None, client=None)

    # raw gets the untransformed snapshot; staging gets transform(reloaded raw).
    assert calls == [
        ("truncate", "raw.website_events"),
        ("write", "raw.website_events", raw_df),
        ("truncate", "staging.website_events"),
        ("write", "staging.website_events", ("transformed", reloaded)),
    ]
