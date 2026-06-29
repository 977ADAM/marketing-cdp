from __future__ import annotations

from cdp.ingestion.config import SOURCES, Source, source_file


def test_registry_has_all_eight_sources():
    expected = {
        "users", "products", "leads", "campaigns",
        "website_events", "orders", "order_items", "email_events",
    }
    assert set(SOURCES) == expected


def test_every_source_is_well_formed():
    for name, src in SOURCES.items():
        assert isinstance(src, Source)
        assert src.name == name
        assert src.raw_table == f"raw.{name}"
        assert src.staging_table == f"staging.{name}"
        assert len(src.business_key) >= 1
        assert callable(src.transform)


def test_partitioned_flags():
    partitioned = {"website_events", "orders", "order_items", "email_events"}
    for name, src in SOURCES.items():
        assert src.partitioned == (name in partitioned)


def test_source_file_snapshot_vs_partitioned():
    snap = source_file(SOURCES["users"])
    assert str(snap).endswith("users/users.csv")
    part = source_file(SOURCES["website_events"], "2025-06-17")
    assert str(part).endswith("website_events/events_2025-06-17.csv")
