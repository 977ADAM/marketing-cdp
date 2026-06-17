# Ingestion — Design Spec (CDP MVP v1, sub-project #2)

**Date:** 2026-06-17
**Status:** Approved (design), pending implementation plan
**Sub-project:** #2 of 5 in the CDP MVP v1 roadmap
**Depends on:** #1 Data Generator (produces the CSV input under `data/raw/`)

## Context

Second sub-project of the marketing CDP. Pipeline position:

```
Data Generator (#1) -> [Ingestion (#2)] -> Customer 360 (#3) -> Segments (#4) -> Marketing Analytics (#5)
```

Ingestion takes the partitioned CSV exports produced by the data generator and
lands them in ClickHouse across two layers (raw, then staging), orchestrated by
Airflow and transformed by PySpark. The boundary at the end of this sub-project:
clean, typed, deduplicated `staging.*` tables for all 8 sources, ready for
identity resolution in Customer 360.

### Input (from sub-project #1)
CSV under `data/raw/`:
- Snapshots (single files): `users/users.csv`, `products/products.csv`,
  `crm/leads.csv`, `email/campaigns.csv`
- Date-partitioned: `website_events/events_YYYY-MM-DD.csv`,
  `orders/orders_YYYY-MM-DD.csv`, `orders/order_items_YYYY-MM-DD.csv`,
  `email/email_events_YYYY-MM-DD.csv`

Source record schemas are defined in `src/cdp/datagen/models.py`. Data spans
Jun 2025 – Jun 2026. Identifiers are intentionally messy/overlapping (typos,
multi-device, anonymous traffic) — ingestion preserves this messiness; identity
resolution is sub-project #3's job.

### Current infrastructure state
`docker-compose.yml` is a skeleton: vanilla `apache/airflow:2.10.5`
(init/webserver/scheduler) + Postgres (Airflow metadata) + ClickHouse 24.8.
There is no PySpark, no DAGs volume, no ClickHouse driver. Building this
infrastructure is part of the sub-project.

## Goal

A deterministic, idempotent, incremental ETL: Airflow DAG `cdp_ingestion` runs
`@daily` with backfill over the data period; each run lands one date's
partitions into ClickHouse `raw.*`, transforms into `staging.*`, and gates on
data-quality checks. PySpark is the single transform engine throughout.

## Section 1 — Architecture & data flow

```
data/raw/*.csv (generator output, date-partitioned)
   |
   v  Airflow DAG cdp_ingestion (@daily, backfill Jun2025–Jun2026)
   |     PySpark local mode inside the Airflow worker
   |     (custom image: Java + pyspark + clickhouse-jdbc)
   |
   |  init_schema -> snapshots(full refresh) -> raw_<src>(per date) -> stg_<src> -> dq_checks
   v
ClickHouse: raw.* (audit, as-is + metadata) -> staging.* (typed, clean, deduped)
   |
   v  (boundary) input for sub-project #3 Customer 360
```

**Principles:**
- **Spark is the single engine:** reads CSV, writes raw, reads raw, transforms,
  writes staging. Writes to ClickHouse use the **Spark JDBC datasource + the
  `clickhouse-jdbc` driver** (reliable, well-trodden for local mode). DDL,
  idempotency operations, and DQ checks use the Python **`clickhouse-connect`**
  client.
- **Idempotency:** partitioned tables — `DROP PARTITION` for the date before
  insert; snapshots — `TRUNCATE` + reload. Any date re-run is safe.
- **Incremental by date:** one DAG run = one date; backfill replays history.

## Section 2 — ClickHouse schema (raw & staging)

16 tables: one `raw` and one `staging` table per source. Two namespaces/databases
`raw` and `staging`.

### Raw layer — `MergeTree`, data "as-is"
- Source columns stored as **String** (minimal type assumptions), plus metadata:
  `_source_file String`, `_loaded_at DateTime DEFAULT now()`, `_batch_id String`.
- Partitioned sources (`website_events`, `orders`, `order_items`, `email_events`):
  add `event_date Date` (= partition date / `execution_date`, set by Spark when
  reading the file), `PARTITION BY toYYYYMMDD(event_date)`, `ORDER BY` business key.
- Snapshots (`users`, `products`, `leads`, `campaigns`): `PARTITION BY tuple()`,
  `ORDER BY` id; refreshed via `TRUNCATE` + reload.

Example:
```sql
CREATE TABLE IF NOT EXISTS raw.website_events (
    event_id String, anonymous_id String, device_id String, session_id String,
    event_type String, product_id String, timestamp String,
    utm_source String, utm_medium String, utm_campaign String, email String,
    event_date Date,
    _source_file String, _loaded_at DateTime DEFAULT now(), _batch_id String
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (event_id);
```

### Staging layer — `MergeTree`, typed/clean/deduped
- Correct types: `timestamp DateTime`, `amount Decimal(12,2)`, `quantity UInt32`,
  dates `Date`, flags `UInt8`; `Nullable` where appropriate
  (`product_id Nullable(String)`, `email Nullable(String)`);
  `LowCardinality(String)` for low-cardinality enums (event_type, channels).
- **Dedup by business key** in the transform (event_id; order_id+product_id;
  lead_id; campaign_id; true_user_id; …). Dirty email/phone values are preserved
  as-is (raw material for identity resolution in #3) — only full row/key
  duplicates are removed.
- Same `PARTITION BY toYYYYMMDD(event_date)` for partitioned sources.

```sql
CREATE TABLE IF NOT EXISTS staging.website_events (
    event_id String, anonymous_id String, device_id String, session_id String,
    event_type LowCardinality(String), product_id Nullable(String),
    timestamp DateTime, utm_source LowCardinality(String),
    utm_medium LowCardinality(String), utm_campaign String, email Nullable(String),
    event_date Date
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (event_id);
```

DDL lives as versioned `.sql` in `sql/ddl/raw/` and `sql/ddl/staging/`, applied
idempotently (`CREATE ... IF NOT EXISTS`) by the `init_schema` task.

### Business keys (for dedup & DQ)
| Source | Business key | Partitioned |
|---|---|---|
| users | true_user_id | no (snapshot) |
| products | product_id | no |
| leads | lead_id | no |
| campaigns | campaign_id | no |
| website_events | event_id | yes (event_date) |
| orders | order_id | yes (order_date -> event_date) |
| order_items | (order_id, product_id) | yes (parent order date -> event_date) |
| email_events | (email, campaign_id, event_type, timestamp) | yes (event_date) |

Note: `order_items.csv` is partitioned by the parent order's date, so its
`event_date` equals the run date, same as `orders`.

## Section 3 — PySpark code structure

New package `src/cdp/ingestion/`:
```
src/cdp/ingestion/
  config.py            # ClickHouse conn, data/raw path, source registry (SOURCES)
  spark.py             # build_spark_session() with clickhouse-jdbc jar attached
  clickhouse.py        # clickhouse-connect: apply_ddl, drop_partition, truncate, run_query
  readers.py           # read_partition(src, date)->DF, read_snapshot(src)->DF (CSV -> Spark)
  jdbc.py              # write_df(df, table, mode) — Spark DF -> ClickHouse via JDBC
  transforms/          # pure DataFrame->DataFrame per source (typing, cleaning, dedup)
    website_events.py  orders.py  order_items.py  email_events.py
    users.py  products.py  leads.py  campaigns.py
  jobs/                # thin entry points, called from Airflow tasks
    load_raw.py        # load_raw(src, date): CSV -> raw (drop partition -> insert)
    load_staging.py    # load_staging(src, date): raw -> transform -> staging
    load_snapshot.py   # load_snapshot(src): CSV -> raw -> staging (truncate + reload)
  dq.py                # data-quality checks (row count, dupes, FK invariants)
```

**Source registry `SOURCES`** (config.py) — single source of truth: per source
`name`, file path/pattern, `partitioned: bool`, business key, reference to its
transform function, raw/staging table names. Jobs and the DAG iterate the
registry — no per-source duplication.

**Transforms are pure functions** `transform(df: DataFrame) -> DataFrame`: type
casting, timestamp/date parsing, dedup by key (`dropDuplicates`), NULL
normalization (empty string -> NULL for nullable columns). No side effects ->
unit-testable on tiny local DataFrames.

**Jobs are thin orchestrators:** read (readers) -> (for staging) apply transform
-> write (jdbc), with idempotency via clickhouse.py. Integration concerns are
isolated from pure logic.

## Section 4 — Airflow DAG `cdp_ingestion`

```
dags/cdp_ingestion.py     # thin DAG definition — calls cdp.ingestion.jobs
```

**DAG params:** `schedule="@daily"`, `start_date=2025-06-17`,
`end_date=2026-06-17`, `catchup=True` (backfill), `max_active_runs=4` (so local
Spark doesn't overwhelm the worker), `retries=1`.

**Task graph (one run = one date):**
```
init_schema
  -> [snapshot_users, snapshot_products, snapshot_leads, snapshot_campaigns]   (full refresh)
       -> [raw_website_events, raw_orders, raw_order_items, raw_email_events]   (per date)
            -> [stg_website_events, stg_orders, stg_order_items, stg_email_events]
                 -> dq_checks
```
- Snapshots reload every run (idempotent truncate+reload) — simple and
  predictable; not optimizing to "load once" (YAGNI).
- `raw_<src>` / `stg_<src>` — one `PythonOperator` task per source, calling
  `load_raw`/`load_staging` from the registry. Parallel within a layer; staging
  depends on its own raw.
- `dq_checks` — final task; failure fails the DAG for that date.
- Task-level idempotency -> any date re-run is clean.

**Where Spark runs:** each task builds a local `SparkSession`
(`build_spark_session`) inside the Airflow worker. Short-lived per-task sessions
— simpler and more isolated.

## Section 5 — Infrastructure (docker-compose + Dockerfile)

**Custom Airflow image** (`docker/airflow/Dockerfile` on top of
`apache/airflow:2.10.5`):
- Java (JRE 17) for PySpark local mode
- Python packages: `pyspark`, `clickhouse-connect`, and the `cdp` package
  (editable install / mounted)
- `clickhouse-jdbc` driver (fat jar) at a known path for the Spark JDBC datasource

**Compose changes:**
- All Airflow services (init/webserver/scheduler) build from the custom
  Dockerfile (`build:` instead of `image:`).
- **Volumes:** `./dags:/opt/airflow/dags`, `./src:/opt/airflow/src` (or install
  the package), `./sql:/opt/airflow/sql`, `./data:/opt/airflow/data` (access to
  `data/raw`), `./jars:/opt/airflow/jars`.
- `AIRFLOW__CORE__EXECUTOR=LocalExecutor`, `PYTHONPATH=/opt/airflow/src`,
  ClickHouse connection env (host `clickhouse`, dbs raw/staging, credentials).
- ClickHouse: add a persistence volume (`./.clickhouse:/var/lib/clickhouse`) and
  create databases `raw`/`staging` (via init or the DDL task).
- Networking: the Airflow worker reaches `clickhouse:8123/9000` by service name.

**Makefile (convenience):**
- `make up` / `make down` — bring the stack up/down
- `make init` — apply DDL (alternative/complement to the `init_schema` task)
- `make gen` — run the data generator (`uv run python -m cdp.datagen.generate`)
- `make test` — pytest

Exact driver/Spark versions compatible with ClickHouse 24.8 are pinned during
the implementation plan.

## Section 6 — Testing & Data Quality

**Unit tests for transforms** (`tests/ingestion/transforms/`):
- A shared session-scoped pytest fixture builds a local `SparkSession`
  (`local[1]`) so JVM startup is paid once.
- Per transform function: a test on a tiny hand-built DataFrame (a few rows)
  verifying type casting, timestamp/date parsing, dedup by key, empty-string ->
  NULL, and preservation of dirty email/phone values.
- Pure functions -> fast, deterministic, no ClickHouse needed.

**Data-quality checks** (`dq.py`, run by the `dq_checks` task; also callable as
tests):
- **Row count > 0** for loaded partitions where data is expected.
- **No duplicates** by business key in staging (`count() == countDistinct(key)`).
- **FK invariants:** `staging.order_items.order_id ⊆ staging.orders.order_id`;
  `staging.website_events.product_id` (where not NULL) `⊆ staging.products.product_id`.
- **Type/range consistency:** `amount >= 0`, `event_type ∈ {page_view, product_view,
  add_to_cart, checkout, purchase}`, dates within the data period.
- Any failure -> exception -> task fails -> DAG red for that date.

## Out of scope (this sub-project)
- Identity resolution / unified profile (sub-project #3).
- Segmentation (#4), analytics marts (#5).
- **Mini end-to-end test** (tiny dataset -> jobs -> ClickHouse -> assert):
  deferred to a follow-up, not in MVP.
- A real distributed Spark cluster (using local mode); native ClickHouse Spark
  connector (using JDBC instead).

## Follow-ups (noted, not in MVP)
- Mini e2e test in CI (against a ClickHouse service/testcontainer).
- Optionally split snapshots into a separate, less-frequent DAG.
- Carry `_batch_id`/lineage into staging if later auditing needs it.
