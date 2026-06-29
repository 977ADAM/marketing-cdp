CREATE TABLE IF NOT EXISTS staging.orders (
    order_id String, user_id Nullable(String), email String, phone String,
    amount Decimal(12,2), status LowCardinality(String),
    order_date Date, event_date Date
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (order_id);
