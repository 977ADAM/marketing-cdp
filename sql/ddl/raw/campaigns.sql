CREATE TABLE IF NOT EXISTS raw.campaigns (
    campaign_id String, subject String, channel String, send_date String,
    _source_file String, _loaded_at DateTime DEFAULT now(), _batch_id String
) ENGINE = MergeTree PARTITION BY tuple() ORDER BY (campaign_id);
