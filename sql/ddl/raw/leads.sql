CREATE TABLE IF NOT EXISTS raw.leads (
    lead_id String, email String, phone String, first_name String,
    last_name String, status String, created_date String,
    _source_file String, _loaded_at DateTime DEFAULT now(), _batch_id String
) ENGINE = MergeTree PARTITION BY tuple() ORDER BY (lead_id);
