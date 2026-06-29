CREATE TABLE IF NOT EXISTS staging.email_events (
    email String, campaign_id String,
    event_type LowCardinality(String), timestamp DateTime, event_date Date
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (email, campaign_id, event_type, timestamp);
