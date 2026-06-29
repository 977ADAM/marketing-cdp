from __future__ import annotations

from cdp.ingestion.transforms._common import blank_to_null


def test_blank_to_null_converts_empty_and_whitespace(spark):
    df = spark.createDataFrame([{"x": "a"}, {"x": ""}, {"x": "  "}])
    out = [r["y"] for r in df.select(blank_to_null("x").alias("y")).collect()]
    assert out == ["a", None, None]
