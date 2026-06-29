from __future__ import annotations

import datetime as dt

from cdp.ingestion.transforms.campaigns import transform


def test_campaigns_transform(spark):
    rows = [
        {"campaign_id": "C1", "subject": "Hi", "channel": "email", "send_date": "2025-08-01"},
        {"campaign_id": "C1", "subject": "Hi", "channel": "email", "send_date": "2025-08-01"},
    ]
    out = transform(spark.createDataFrame(rows)).collect()
    assert len(out) == 1
    assert out[0]["send_date"] == dt.date(2025, 8, 1)
