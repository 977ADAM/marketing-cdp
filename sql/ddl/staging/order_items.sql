CREATE TABLE IF NOT EXISTS staging.order_items (
    order_id String, product_id String,
    quantity UInt32, price Decimal(12,2), event_date Date
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (order_id, product_id);
