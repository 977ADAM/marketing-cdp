import csv
from datetime import date

from cdp.datagen.models import Product, Order
from cdp.datagen.writers import write_csv, write_partitioned


def test_write_csv_single_file(tmp_path):
    products = [Product("P00001", "A", "books", 1.0), Product("P00002", "B", "home", 2.0)]
    path = tmp_path / "products.csv"
    write_csv(products, path)
    rows = list(csv.DictReader(path.open()))
    assert len(rows) == 2
    assert rows[0]["product_id"] == "P00001"


def test_write_partitioned_by_date(tmp_path):
    orders = [
        Order("O1", "U1", "a@x.com", "1", 10.0, "completed", date(2025, 7, 1)),
        Order("O2", "U2", "b@x.com", "2", 20.0, "completed", date(2025, 7, 2)),
        Order("O3", "U3", "c@x.com", "3", 30.0, "completed", date(2025, 7, 1)),
    ]
    write_partitioned(orders, tmp_path, "orders", lambda o: o.order_date)
    assert (tmp_path / "orders_2025-07-01.csv").exists()
    assert (tmp_path / "orders_2025-07-02.csv").exists()
    day1 = list(csv.DictReader((tmp_path / "orders_2025-07-01.csv").open()))
    assert len(day1) == 2


def test_write_csv_empty_is_noop(tmp_path):
    path = tmp_path / "empty.csv"
    write_csv([], path)
    assert not path.exists()
