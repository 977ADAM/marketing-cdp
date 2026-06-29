# CDP — Customer Data Platform

## Data Generator (sub-project #1)

Generates synthetic, connected marketing source data as partitioned CSVs.

```bash
# fast dev run (~2% scale)
uv run python -m cdp.datagen.generate --scale 0.02 --out data/raw

# full run (100k users, 1M events, 100k orders)
uv run python -m cdp.datagen.generate --out data/raw
```

Output layout: `data/raw/{users,products,website_events,crm,email,orders}/`.
See `docs/superpowers/specs/2026-06-17-data-generator-design.md` for the design.

## Ingestion (sub-project #2)

Airflow + PySpark ETL: partitioned CSV under `data/raw/` → ClickHouse `raw.*`
(as-is + metadata) → typed/deduplicated `staging.*`, gated by data-quality checks.

### Prerequisites
- Docker + Docker Compose
- For local unit tests only: Java 17 on PATH (PySpark needs a JVM)

### Run the stack
```bash
make jars   # download the clickhouse-jdbc driver into ./jars
make gen    # generate a small dataset (scale 0.02) into data/raw
make up     # build the custom Airflow image and start Airflow + ClickHouse
```
Airflow UI: http://localhost:8080 (admin / admin). Enable/trigger the
`cdp_ingestion` DAG, or run a single date directly:
```bash
docker compose exec airflow-scheduler airflow dags test cdp_ingestion 2025-06-17
```

### Tests
```bash
make test   # uv run pytest (transform/DQ/job unit tests; DAG-parse test runs in the container)
```

### Layout
- `src/cdp/ingestion/` — config + SOURCES registry, Spark/JDBC glue, transforms, jobs, DQ
- `sql/ddl/` — versioned raw + staging DDL
- `dags/cdp_ingestion.py` — the DAG
- `docker/airflow/Dockerfile`, `docker-compose.yml`, `Makefile` — infrastructure
See `docs/superpowers/specs/2026-06-17-ingestion-design.md` for the design.
