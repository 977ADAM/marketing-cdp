from __future__ import annotations

import datetime as dt

from cdp.ingestion.transforms.campaigns import transform


def test_campaigns_transform(spark):
    rows = [
        {"campaign_id": "C1", "subject": "Hi", "channel": "email", "send_date": "2025-08-01"},
        {"campaign_id": "C1", "subject": "Hi", "channel": "email", "send_date": "2025-08-01"},
        {"campaign_id": "C2", "subject": "Yo", "channel": "sms", "send_date": "2025-08-02"},
    ]
    out = {r["campaign_id"]: r for r in transform(spark.createDataFrame(rows)).collect()}
    assert set(out) == {"C1", "C2"}                       # dedup kept both distinct campaigns
    assert out["C1"]["send_date"] == dt.date(2025, 8, 1)
