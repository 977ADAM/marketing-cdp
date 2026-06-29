CREATE TABLE IF NOT EXISTS raw.order_items (
    order_id String, product_id String, quantity String, price String,
    event_date Date,
    _source_file String, _loaded_at DateTime DEFAULT now(), _batch_id String
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (order_id, product_id);
