from __future__ import annotations

import datetime as dt

from cdp.ingestion.transforms.email_events import transform


def _row(**over):
    base = {
        "email": "a@x.com", "campaign_id": "C1", "event_type": "open",
        "timestamp": "2025-08-01 09:00:00", "event_date": "2025-08-01",
    }
    base.update(over)
    return base


def test_email_events_transform(spark):
    rows = [_row(), _row(), _row(event_type="click")]
    out = {r["event_type"]: r for r in transform(spark.createDataFrame(rows)).collect()}
    assert set(out) == {"open", "click"}                     # dedup by full business key
    assert out["open"]["timestamp"] == dt.datetime(2025, 8, 1, 9, 0, 0)
    assert out["open"]["event_date"] == dt.date(2025, 8, 1)
