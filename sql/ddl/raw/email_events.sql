CREATE TABLE IF NOT EXISTS raw.email_events (
    email String, campaign_id String, event_type String, timestamp String,
    event_date Date,
    _source_file String, _loaded_at DateTime DEFAULT now(), _batch_id String
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (email, campaign_id, event_type, timestamp);
