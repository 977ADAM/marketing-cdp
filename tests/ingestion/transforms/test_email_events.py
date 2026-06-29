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
    out = transform(spark.createDataFrame(rows)).collect()
    assert len(out) == 2                                     # dedup by full business key
    types = {r["event_type"] for r in out}
    assert types == {"open", "click"}
    assert out[0]["timestamp"].__class__ is dt.datetime
