from __future__ import annotations

import pytest

from cdp.ingestion.dq import (
    DataQualityError,
    check_no_negative,
    check_row_count_positive,
    check_subset,
    check_unique_key,
    check_values_in,
)


def test_row_count_positive(spark):
    df = spark.createDataFrame([{"a": "1"}])
    check_row_count_positive(df, "orders")  # no raise
    with pytest.raises(DataQualityError):
        check_row_count_positive(spark.createDataFrame([], "a string"), "orders")


def test_unique_key(spark):
    ok = spark.createDataFrame([{"k": "1"}, {"k": "2"}])
    check_unique_key(ok, ["k"], "orders")  # no raise
    dup = spark.createDataFrame([{"k": "1"}, {"k": "1"}])
    with pytest.raises(DataQualityError):
        check_unique_key(dup, ["k"], "orders")


def test_unique_composite_key(spark):
    ok = spark.createDataFrame([{"k1": "O1", "k2": "P1"}, {"k1": "O1", "k2": "P2"}])
    check_unique_key(ok, ["k1", "k2"], "order_items")  # no raise
    dup = spark.createDataFrame([{"k1": "O1", "k2": "P1"}, {"k1": "O1", "k2": "P1"}])
    with pytest.raises(DataQualityError):
        check_unique_key(dup, ["k1", "k2"], "order_items")


def test_values_in_accepts_generator(spark):
    bad = spark.createDataFrame([{"event_type": "bogus"}])
    with pytest.raises(DataQualityError, match="page_view"):
        check_values_in(bad, "event_type", (v for v in ("page_view", "purchase")), "website_events")


def test_no_negative(spark):
    ok = spark.createDataFrame([{"amount": 1.0}, {"amount": 0.0}])
    check_no_negative(ok, "amount", "orders")  # no raise
    bad = spark.createDataFrame([{"amount": -1.0}])
    with pytest.raises(DataQualityError):
        check_no_negative(bad, "amount", "orders")


def test_values_in(spark):
    ok = spark.createDataFrame([{"event_type": "page_view"}])
    check_values_in(ok, "event_type", {"page_view", "purchase"}, "website_events")
    bad = spark.createDataFrame([{"event_type": "bogus"}])
    with pytest.raises(DataQualityError):
        check_values_in(bad, "event_type", {"page_view", "purchase"}, "website_events")


def test_subset(spark):
    parent = spark.createDataFrame([{"id": "P1"}, {"id": "P2"}])
    child_ok = spark.createDataFrame([{"fk": "P1"}])
    check_subset(child_ok, "fk", parent, "id", "order_items->orders")  # no raise
    child_bad = spark.createDataFrame([{"fk": "P9"}])
    with pytest.raises(DataQualityError):
        check_subset(child_bad, "fk", parent, "id", "order_items->orders")
