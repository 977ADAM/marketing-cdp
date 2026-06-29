CREATE TABLE IF NOT EXISTS staging.campaigns (
    campaign_id String, subject String,
    channel LowCardinality(String), send_date Date
) ENGINE = MergeTree PARTITION BY tuple() ORDER BY (campaign_id);
