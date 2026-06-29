from __future__ import annotations

import datetime as dt

from cdp.ingestion.transforms.website_events import transform


def _row(**over):
    base = {
        "event_id": "E1", "anonymous_id": "anon1", "device_id": "d1", "session_id": "s1",
        "event_type": "page_view", "product_id": "P1", "timestamp": "2025-06-17 10:00:00",
        "utm_source": "google", "utm_medium": "cpc", "utm_campaign": "summer",
        "email": "a@x.com", "event_date": "2025-06-17",
    }
    base.update(over)
    return base


def test_website_events_transform(spark):
    rows = [_row(), _row(), _row(event_id="E2", product_id="", email="")]
    out = {r["event_id"]: r for r in transform(spark.createDataFrame(rows)).collect()}
    assert set(out) == {"E1", "E2"}                          # dedup by event_id
    assert out["E1"]["timestamp"] == dt.datetime(2025, 6, 17, 10, 0, 0)
    assert out["E1"]["event_date"] == dt.date(2025, 6, 17)
    assert out["E2"]["product_id"] is None and out["E2"]["email"] is None
