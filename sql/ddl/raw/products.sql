CREATE TABLE IF NOT EXISTS raw.products (
    product_id String, name String, category String, price String,
    _source_file String, _loaded_at DateTime DEFAULT now(), _batch_id String
) ENGINE = MergeTree PARTITION BY tuple() ORDER BY (product_id);
