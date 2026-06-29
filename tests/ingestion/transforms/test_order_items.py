from __future__ import annotations

import datetime as dt
from decimal import Decimal

from cdp.ingestion.transforms.order_items import transform


def test_order_items_transform(spark):
    rows = [
        {"order_id": "O1", "product_id": "P1", "quantity": "2", "price": "5.00", "event_date": "2025-06-17"},
        {"order_id": "O1", "product_id": "P1", "quantity": "2", "price": "5.00", "event_date": "2025-06-17"},
        {"order_id": "O1", "product_id": "P2", "quantity": "1", "price": "9.99", "event_date": "2025-06-17"},
    ]
    out = {(r["order_id"], r["product_id"]): r for r in transform(spark.createDataFrame(rows)).collect()}
    assert set(out) == {("O1", "P1"), ("O1", "P2")}          # dedup by (order_id, product_id)
    assert out[("O1", "P1")]["quantity"] == 2
    assert out[("O1", "P2")]["price"] == Decimal("9.99")
    assert out[("O1", "P1")]["event_date"] == dt.date(2025, 6, 17)
