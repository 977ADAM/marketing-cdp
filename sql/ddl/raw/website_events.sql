CREATE TABLE IF NOT EXISTS raw.website_events (
    event_id String, anonymous_id String, device_id String, session_id String,
    event_type String, product_id String, timestamp String,
    utm_source String, utm_medium String, utm_campaign String, email String,
    event_date Date,
    _source_file String, _loaded_at DateTime DEFAULT now(), _batch_id String
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (event_id);
