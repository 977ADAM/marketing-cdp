CREATE TABLE IF NOT EXISTS staging.leads (
    lead_id String, email Nullable(String), phone Nullable(String),
    first_name String, last_name String,
    status LowCardinality(String), created_date Date
) ENGINE = MergeTree PARTITION BY tuple() ORDER BY (lead_id);
