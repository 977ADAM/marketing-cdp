from __future__ import annotations

from decimal import Decimal

from cdp.ingestion.transforms.products import transform


def test_products_transform(spark):
    rows = [
        {"product_id": "P1", "name": "Widget", "category": "home", "price": "19.99"},
        {"product_id": "P1", "name": "Widget", "category": "home", "price": "19.99"},
        {"product_id": "P2", "name": "Gadget", "category": "books", "price": "5.00"},
    ]
    out = {r["product_id"]: r for r in transform(spark.createDataFrame(rows)).collect()}
    assert set(out) == {"P1", "P2"}
    assert out["P1"]["price"] == Decimal("19.99")
