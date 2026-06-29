from __future__ import annotations

import datetime as dt

from cdp.ingestion.transforms.leads import transform


def test_leads_transform(spark):
    rows = [
        {"lead_id": "L1", "email": "l@x.com", "phone": "9", "first_name": "C",
         "last_name": "D", "status": "new", "created_date": "2025-07-01"},
        {"lead_id": "L1", "email": "l@x.com", "phone": "9", "first_name": "C",
         "last_name": "D", "status": "new", "created_date": "2025-07-01"},
        {"lead_id": "L2", "email": "", "phone": "", "first_name": "E",
         "last_name": "F", "status": "converted", "created_date": "2025-07-02"},
    ]
    out = {r["lead_id"]: r for r in transform(spark.createDataFrame(rows)).collect()}
    assert set(out) == {"L1", "L2"}
    assert out["L1"]["created_date"] == dt.date(2025, 7, 1)
    assert out["L2"]["email"] is None and out["L2"]["phone"] is None
