from cdp.datagen.models import Product, to_row


def test_to_row_returns_flat_dict():
    p = Product(product_id="P00001", name="Thing", category="books", price=9.99)
    row = to_row(p)
    assert row == {"product_id": "P00001", "name": "Thing", "category": "books", "price": 9.99}
