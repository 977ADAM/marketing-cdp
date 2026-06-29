CREATE TABLE IF NOT EXISTS staging.users (
    true_user_id String, first_name String, last_name String,
    email Nullable(String), phone Nullable(String), registration_date Date,
    channel LowCardinality(String), city String, archetype LowCardinality(String)
) ENGINE = MergeTree PARTITION BY tuple() ORDER BY (true_user_id);
