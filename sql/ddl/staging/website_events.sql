CREATE TABLE IF NOT EXISTS staging.website_events (
    event_id String, anonymous_id String, device_id String, session_id String,
    event_type LowCardinality(String), product_id Nullable(String),
    timestamp DateTime, utm_source LowCardinality(String),
    utm_medium LowCardinality(String), utm_campaign String, email Nullable(String),
    event_date Date
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (event_id);
