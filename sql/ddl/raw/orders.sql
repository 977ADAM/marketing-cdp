CREATE TABLE IF NOT EXISTS raw.orders (
    order_id String, user_id String, email String, phone String,
    amount String, status String, order_date String,
    event_date Date,
    _source_file String, _loaded_at DateTime DEFAULT now(), _batch_id String
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (order_id);
