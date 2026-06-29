CREATE TABLE IF NOT EXISTS raw.users (
    true_user_id String, first_name String, last_name String,
    email String, phone String, registration_date String,
    channel String, city String, archetype String,
    _source_file String, _loaded_at DateTime DEFAULT now(), _batch_id String
) ENGINE = MergeTree PARTITION BY tuple() ORDER BY (true_user_id);
