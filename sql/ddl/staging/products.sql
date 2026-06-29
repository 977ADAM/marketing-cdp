CREATE TABLE IF NOT EXISTS staging.products (
    product_id String, name String,
    category LowCardinality(String), price Decimal(12,2)
) ENGINE = MergeTree PARTITION BY tuple() ORDER BY (product_id);
