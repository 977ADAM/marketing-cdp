from __future__ import annotations

import datetime as dt
from decimal import Decimal

from cdp.ingestion.transforms.orders import transform


def _row(**over):
    base = {
        "order_id": "O1", "user_id": "U1", "email": "a@x.com", "phone": "1",
        "amount": "42.50", "status": "completed",
        "order_date": "2025-06-17", "event_date": "2025-06-17",
    }
    base.update(over)
    return base


def test_orders_transform(spark):
    rows = [_row(), _row(), _row(order_id="O2", user_id=""), _row(order_id="O3", email="", phone="")]
    out = {r["order_id"]: r for r in transform(spark.createDataFrame(rows)).collect()}
    assert set(out) == {"O1", "O2", "O3"}
    assert out["O1"]["amount"] == Decimal("42.50")
    assert out["O1"]["order_date"] == dt.date(2025, 6, 17)
    assert out["O1"]["event_date"] == dt.date(2025, 6, 17)
    assert out["O2"]["user_id"] is None
    assert out["O3"]["email"] == "" and out["O3"]["phone"] == ""   # dirty values preserved, not nulled
