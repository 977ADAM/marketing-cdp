# Ingestion Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build an idempotent, incremental Airflow + PySpark ETL that lands the data generator's partitioned CSV into ClickHouse `raw.*` (as-is + metadata) and transforms it into typed, deduplicated `staging.*` tables for all 8 sources, gated by data-quality checks.

**Architecture:** PySpark (local mode, inside the Airflow worker) is the single transform engine: it reads CSV, writes `raw`, reads `raw`, transforms, and writes `staging` via the Spark JDBC datasource + the `clickhouse-jdbc` driver. DDL, partition drops, truncates, and DQ queries use the Python `clickhouse-connect` client. A single `SOURCES` registry (in `config.py`) is the source of truth; jobs and the DAG iterate it so there is no per-source duplication. Idempotency: partitioned tables `DROP PARTITION` before insert; snapshots `TRUNCATE` + reload.

**Tech Stack:** Python 3.11, PySpark 3.5.3, ClickHouse 24.8, `clickhouse-connect` (Python client), `clickhouse-jdbc` 0.6.5 (fat "all" jar, for the Spark JDBC datasource), Apache Airflow 2.10.5 (LocalExecutor), Docker Compose, pytest, uv.

**Spec:** `docs/superpowers/specs/2026-06-17-ingestion-design.md`

**Prerequisites for local unit tests:** Java 17 (JRE) must be on the developer's PATH so PySpark `local[1]` can start a JVM. Transform/DQ unit tests need only `pyspark` + Java — no ClickHouse, no JDBC jar. The JDBC jar and ClickHouse are only exercised inside the Docker stack (mini end-to-end is explicitly out of scope per the spec).

---

## File Structure

New package `src/cdp/ingestion/`:

- `config.py` — `Source` dataclass + `SOURCES` registry (single source of truth); ClickHouse connection settings and `data/raw`, `jars` paths read from env; `source_file()` path helper.
- `spark.py` — `build_spark_session()` with the `clickhouse-jdbc` jar attached.
- `clickhouse.py` — `clickhouse-connect` wrapper: `get_client`, `apply_ddl`, `drop_partition`, `truncate`, `run`, `fetch`.
- `jdbc.py` — Spark JDBC bridge: `jdbc_url`, `write_df` (DF → ClickHouse), `read_table` (ClickHouse → DF).
- `readers.py` — `read_snapshot`, `read_partition` (CSV → all-String Spark DF + metadata columns).
- `transforms/_common.py` — shared column helpers (`blank_to_null`).
- `transforms/{users,products,leads,campaigns,website_events,orders,order_items,email_events}.py` — one pure `transform(df) -> df` per source (typing, cleaning, dedup).
- `dq.py` — `DataQualityError` + pure data-quality assertions on DataFrames.
- `jobs/{load_raw,load_staging,load_snapshot}.py` — thin orchestrators (read → transform → write, with idempotency).

DDL (versioned SQL):
- `sql/ddl/databases.sql`
- `sql/ddl/raw/*.sql` (8 files)
- `sql/ddl/staging/*.sql` (8 files)

Airflow:
- `dags/cdp_ingestion.py` — thin DAG, iterates `SOURCES`, calls `cdp.ingestion.jobs`.

Infrastructure:
- `docker/airflow/Dockerfile` — custom Airflow image (Java 17 + pyspark + clickhouse-connect).
- `scripts/download_jars.sh` — fetches the `clickhouse-jdbc` fat jar into `jars/`.
- `docker-compose.yml` — updated to build the custom image, mount volumes, add ClickHouse persistence.
- `Makefile` — `up`/`down`/`init`/`gen`/`jars`/`test`.

Tests (mirror `tests/datagen/` style — plain pytest, no classes):
- `tests/ingestion/__init__.py`, `tests/ingestion/conftest.py` (session-scoped `spark` fixture)
- `tests/ingestion/test_config.py`
- `tests/ingestion/transforms/__init__.py`, `tests/ingestion/transforms/test_*.py` (8)
- `tests/ingestion/test_dq.py`
- `tests/ingestion/test_jobs.py`
- `tests/ingestion/test_dag.py` (guarded with `importorskip("airflow")`)

---

## Task 1: Dependencies + package skeleton + SOURCES registry

**Files:**
- Modify: `pyproject.toml`
- Create: `src/cdp/ingestion/__init__.py`
- Create: `src/cdp/ingestion/config.py`
- Create: `tests/ingestion/__init__.py`
- Create: `tests/ingestion/conftest.py`
- Create: `tests/ingestion/transforms/__init__.py`
- Test: `tests/ingestion/test_config.py`

- [ ] **Step 1: Add runtime dependencies via uv**

Run:
```bash
uv add pyspark==3.5.3 "clickhouse-connect>=0.8,<0.9"
```
Expected: `pyproject.toml` `dependencies` now includes `pyspark==3.5.3` and `clickhouse-connect`; `uv.lock` updated; exit 0.

- [ ] **Step 2: Create empty package + test package markers**

Create `src/cdp/ingestion/__init__.py` (empty file).

Create `tests/ingestion/__init__.py` (empty file).

Create `tests/ingestion/transforms/__init__.py` (empty file).

- [ ] **Step 3: Create the session-scoped Spark fixture**

Create `tests/ingestion/conftest.py`:
```python
from __future__ import annotations

import pytest


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("cdp-tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
```

- [ ] **Step 4: Write the failing registry test**

Create `tests/ingestion/test_config.py`:
```python
from __future__ import annotations

from cdp.ingestion.config import SOURCES, Source, source_file


def test_registry_has_all_eight_sources():
    expected = {
        "users", "products", "leads", "campaigns",
        "website_events", "orders", "order_items", "email_events",
    }
    assert set(SOURCES) == expected


def test_every_source_is_well_formed():
    for name, src in SOURCES.items():
        assert isinstance(src, Source)
        assert src.name == name
        assert src.raw_table == f"raw.{name}"
        assert src.staging_table == f"staging.{name}"
        assert len(src.business_key) >= 1
        assert callable(src.transform)


def test_partitioned_flags():
    partitioned = {"website_events", "orders", "order_items", "email_events"}
    for name, src in SOURCES.items():
        assert src.partitioned == (name in partitioned)


def test_source_file_snapshot_vs_partitioned():
    snap = source_file(SOURCES["users"])
    assert str(snap).endswith("users/users.csv")
    part = source_file(SOURCES["website_events"], "2025-06-17")
    assert str(part).endswith("website_events/events_2025-06-17.csv")
```

- [ ] **Step 5: Run the test to verify it fails**

Run: `uv run pytest tests/ingestion/test_config.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'cdp.ingestion.config'`.

- [ ] **Step 6: Implement config with the SOURCES registry**

Create `src/cdp/ingestion/config.py`:
```python
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from cdp.ingestion.transforms import (
    campaigns,
    email_events,
    leads,
    order_items,
    orders,
    products,
    users,
    website_events,
)

# --- ClickHouse connection (overridable via env; defaults match docker-compose) ---
CH_HOST = os.environ.get("CLICKHOUSE_HOST", "localhost")
CH_PORT = int(os.environ.get("CLICKHOUSE_PORT", "8123"))
CH_USER = os.environ.get("CLICKHOUSE_USER", "default")
CH_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD", "password")
RAW_DB = "raw"
STAGING_DB = "staging"

# --- Filesystem locations ---
DATA_RAW = Path(os.environ.get("CDP_DATA_RAW", "data/raw"))
JARS_DIR = Path(os.environ.get("CDP_JARS_DIR", "jars"))
CLICKHOUSE_JDBC_JAR = JARS_DIR / "clickhouse-jdbc-0.6.5-all.jar"


@dataclass(frozen=True)
class Source:
    name: str
    partitioned: bool
    business_key: tuple[str, ...]
    path_template: str  # snapshot: "users/users.csv"; partitioned: "orders/orders_{date}.csv"
    transform: Callable

    @property
    def raw_table(self) -> str:
        return f"{RAW_DB}.{self.name}"

    @property
    def staging_table(self) -> str:
        return f"{STAGING_DB}.{self.name}"


SOURCES: dict[str, Source] = {
    s.name: s
    for s in [
        Source("users", False, ("true_user_id",), "users/users.csv", users.transform),
        Source("products", False, ("product_id",), "products/products.csv", products.transform),
        Source("leads", False, ("lead_id",), "crm/leads.csv", leads.transform),
        Source("campaigns", False, ("campaign_id",), "email/campaigns.csv", campaigns.transform),
        Source("website_events", True, ("event_id",), "website_events/events_{date}.csv", website_events.transform),
        Source("orders", True, ("order_id",), "orders/orders_{date}.csv", orders.transform),
        Source("order_items", True, ("order_id", "product_id"), "orders/order_items_{date}.csv", order_items.transform),
        Source("email_events", True, ("email", "campaign_id", "event_type", "timestamp"), "email/email_events_{date}.csv", email_events.transform),
    ]
}


def source_file(src: Source, ds: str | None = None) -> Path:
    """Resolve the CSV path for a source; ``ds`` is 'YYYY-MM-DD' for partitioned sources."""
    rel = src.path_template.format(date=ds) if src.partitioned else src.path_template
    return DATA_RAW / rel
```

Note: this imports the 8 transform modules, which do not exist yet — Tasks 7–8 create them. Until then `test_config.py` will fail at import. Run the registry test only after Tasks 7–8, OR temporarily complete the transforms first if executing strictly top-to-bottom. To keep the task self-contained, create stub transform modules now (each replaced with real logic later):

Create each of `src/cdp/ingestion/transforms/__init__.py` (empty) and, as temporary stubs, the 8 files `src/cdp/ingestion/transforms/{users,products,leads,campaigns,website_events,orders,order_items,email_events}.py` each containing:
```python
from __future__ import annotations


def transform(df):
    raise NotImplementedError
```

- [ ] **Step 7: Run the test to verify it passes**

Run: `uv run pytest tests/ingestion/test_config.py -v`
Expected: PASS (4 tests).

- [ ] **Step 8: Commit**

```bash
git add pyproject.toml uv.lock src/cdp/ingestion tests/ingestion
git commit -m "feat(ingestion): SOURCES registry, config, deps, spark test fixture"
```

---

## Task 2: Shared transform helper

**Files:**
- Create: `src/cdp/ingestion/transforms/_common.py`
- Test: `tests/ingestion/transforms/test_common.py`

- [ ] **Step 1: Write the failing test**

Create `tests/ingestion/transforms/test_common.py`:
```python
from __future__ import annotations

from cdp.ingestion.transforms._common import blank_to_null


def test_blank_to_null_converts_empty_and_whitespace(spark):
    df = spark.createDataFrame([{"x": "a"}, {"x": ""}, {"x": "  "}])
    out = [r["y"] for r in df.select(blank_to_null("x").alias("y")).collect()]
    assert out == ["a", None, None]
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `uv run pytest tests/ingestion/transforms/test_common.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'cdp.ingestion.transforms._common'`.

- [ ] **Step 3: Implement the helper**

Create `src/cdp/ingestion/transforms/_common.py`:
```python
from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F


def blank_to_null(name: str) -> Column:
    """Empty / whitespace-only string -> NULL; everything else unchanged."""
    col = F.col(name)
    return F.when(F.trim(col) == "", None).otherwise(col)
```

- [ ] **Step 4: Run the test to verify it passes**

Run: `uv run pytest tests/ingestion/transforms/test_common.py -v`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/cdp/ingestion/transforms/_common.py tests/ingestion/transforms/test_common.py
git commit -m "feat(ingestion): blank_to_null column helper"
```

---

## Task 3: Snapshot transforms (users, products, leads, campaigns)

Each transform is a pure `transform(df) -> df`: cast types, blank→NULL for nullable columns, preserve dirty email/phone as-is, dedup by business key. Replaces the Task 1 stubs.

**Files:**
- Modify: `src/cdp/ingestion/transforms/users.py`
- Modify: `src/cdp/ingestion/transforms/products.py`
- Modify: `src/cdp/ingestion/transforms/leads.py`
- Modify: `src/cdp/ingestion/transforms/campaigns.py`
- Test: `tests/ingestion/transforms/test_users.py`, `test_products.py`, `test_leads.py`, `test_campaigns.py`

- [ ] **Step 1: Write failing tests for all four snapshot transforms**

Create `tests/ingestion/transforms/test_users.py`:
```python
from __future__ import annotations

import datetime as dt

from cdp.ingestion.transforms.users import transform


def _rows():
    base = {
        "true_user_id": "U1", "first_name": "A", "last_name": "B",
        "email": "a@x.com", "phone": "123", "registration_date": "2025-06-17",
        "channel": "email", "city": "NY", "archetype": "loyal",
    }
    dup = dict(base)
    blanks = dict(base, true_user_id="U2", email="", phone="  ")
    return [base, dup, blanks]


def test_users_transform(spark):
    out = {r["true_user_id"]: r for r in transform(spark.createDataFrame(_rows())).collect()}
    assert set(out) == {"U1", "U2"}                       # dedup removed the U1 duplicate
    assert out["U1"]["registration_date"] == dt.date(2025, 6, 17)
    assert out["U2"]["email"] is None and out["U2"]["phone"] is None
    assert out["U1"]["email"] == "a@x.com"               # dirty value preserved as-is
```

Create `tests/ingestion/transforms/test_products.py`:
```python
from __future__ import annotations

from decimal import Decimal

from cdp.ingestion.transforms.products import transform


def test_products_transform(spark):
    rows = [
        {"product_id": "P1", "name": "Widget", "category": "home", "price": "19.99"},
        {"product_id": "P1", "name": "Widget", "category": "home", "price": "19.99"},
        {"product_id": "P2", "name": "Gadget", "category": "books", "price": "5.00"},
    ]
    out = {r["product_id"]: r for r in transform(spark.createDataFrame(rows)).collect()}
    assert set(out) == {"P1", "P2"}
    assert out["P1"]["price"] == Decimal("19.99")
```

Create `tests/ingestion/transforms/test_leads.py`:
```python
from __future__ import annotations

import datetime as dt

from cdp.ingestion.transforms.leads import transform


def test_leads_transform(spark):
    rows = [
        {"lead_id": "L1", "email": "l@x.com", "phone": "9", "first_name": "C",
         "last_name": "D", "status": "new", "created_date": "2025-07-01"},
        {"lead_id": "L1", "email": "l@x.com", "phone": "9", "first_name": "C",
         "last_name": "D", "status": "new", "created_date": "2025-07-01"},
        {"lead_id": "L2", "email": "", "phone": "", "first_name": "E",
         "last_name": "F", "status": "converted", "created_date": "2025-07-02"},
    ]
    out = {r["lead_id"]: r for r in transform(spark.createDataFrame(rows)).collect()}
    assert set(out) == {"L1", "L2"}
    assert out["L1"]["created_date"] == dt.date(2025, 7, 1)
    assert out["L2"]["email"] is None
```

Create `tests/ingestion/transforms/test_campaigns.py`:
```python
from __future__ import annotations

import datetime as dt

from cdp.ingestion.transforms.campaigns import transform


def test_campaigns_transform(spark):
    rows = [
        {"campaign_id": "C1", "subject": "Hi", "channel": "email", "send_date": "2025-08-01"},
        {"campaign_id": "C1", "subject": "Hi", "channel": "email", "send_date": "2025-08-01"},
    ]
    out = transform(spark.createDataFrame(rows)).collect()
    assert len(out) == 1
    assert out[0]["send_date"] == dt.date(2025, 8, 1)
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `uv run pytest tests/ingestion/transforms/test_users.py tests/ingestion/transforms/test_products.py tests/ingestion/transforms/test_leads.py tests/ingestion/transforms/test_campaigns.py -v`
Expected: FAIL — `NotImplementedError` (from the Task 1 stubs).

- [ ] **Step 3: Implement the four snapshot transforms**

Write `src/cdp/ingestion/transforms/users.py`:
```python
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from cdp.ingestion.transforms._common import blank_to_null


def transform(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("true_user_id"),
        F.col("first_name"),
        F.col("last_name"),
        blank_to_null("email").alias("email"),
        blank_to_null("phone").alias("phone"),
        F.col("registration_date").cast("date").alias("registration_date"),
        F.col("channel"),
        F.col("city"),
        F.col("archetype"),
    ).dropDuplicates(["true_user_id"])
```

Write `src/cdp/ingestion/transforms/products.py`:
```python
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("product_id"),
        F.col("name"),
        F.col("category"),
        F.col("price").cast("decimal(12,2)").alias("price"),
    ).dropDuplicates(["product_id"])
```

Write `src/cdp/ingestion/transforms/leads.py`:
```python
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from cdp.ingestion.transforms._common import blank_to_null


def transform(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("lead_id"),
        blank_to_null("email").alias("email"),
        blank_to_null("phone").alias("phone"),
        F.col("first_name"),
        F.col("last_name"),
        F.col("status"),
        F.col("created_date").cast("date").alias("created_date"),
    ).dropDuplicates(["lead_id"])
```

Write `src/cdp/ingestion/transforms/campaigns.py`:
```python
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("campaign_id"),
        F.col("subject"),
        F.col("channel"),
        F.col("send_date").cast("date").alias("send_date"),
    ).dropDuplicates(["campaign_id"])
```

- [ ] **Step 4: Run the tests to verify they pass**

Run: `uv run pytest tests/ingestion/transforms/test_users.py tests/ingestion/transforms/test_products.py tests/ingestion/transforms/test_leads.py tests/ingestion/transforms/test_campaigns.py -v`
Expected: PASS (4 tests).

- [ ] **Step 5: Commit**

```bash
git add src/cdp/ingestion/transforms/users.py src/cdp/ingestion/transforms/products.py src/cdp/ingestion/transforms/leads.py src/cdp/ingestion/transforms/campaigns.py tests/ingestion/transforms/test_users.py tests/ingestion/transforms/test_products.py tests/ingestion/transforms/test_leads.py tests/ingestion/transforms/test_campaigns.py
git commit -m "feat(ingestion): snapshot transforms (users, products, leads, campaigns)"
```

---

## Task 4: Event transforms (website_events, orders, order_items, email_events)

Partitioned sources carry an `event_date` column (added by the reader = the run date). Transforms keep it. Replaces the Task 1 stubs.

**Files:**
- Modify: `src/cdp/ingestion/transforms/website_events.py`
- Modify: `src/cdp/ingestion/transforms/orders.py`
- Modify: `src/cdp/ingestion/transforms/order_items.py`
- Modify: `src/cdp/ingestion/transforms/email_events.py`
- Test: `tests/ingestion/transforms/test_website_events.py`, `test_orders.py`, `test_order_items.py`, `test_email_events.py`

- [ ] **Step 1: Write failing tests for all four event transforms**

Create `tests/ingestion/transforms/test_website_events.py`:
```python
from __future__ import annotations

import datetime as dt

from cdp.ingestion.transforms.website_events import transform


def _row(**over):
    base = {
        "event_id": "E1", "anonymous_id": "anon1", "device_id": "d1", "session_id": "s1",
        "event_type": "page_view", "product_id": "P1", "timestamp": "2025-06-17 10:00:00",
        "utm_source": "google", "utm_medium": "cpc", "utm_campaign": "summer",
        "email": "a@x.com", "event_date": "2025-06-17",
    }
    base.update(over)
    return base


def test_website_events_transform(spark):
    rows = [_row(), _row(), _row(event_id="E2", product_id="", email="")]
    out = {r["event_id"]: r for r in transform(spark.createDataFrame(rows)).collect()}
    assert set(out) == {"E1", "E2"}                          # dedup by event_id
    assert out["E1"]["timestamp"] == dt.datetime(2025, 6, 17, 10, 0, 0)
    assert out["E1"]["event_date"] == dt.date(2025, 6, 17)
    assert out["E2"]["product_id"] is None and out["E2"]["email"] is None
```

Create `tests/ingestion/transforms/test_orders.py`:
```python
from __future__ import annotations

import datetime as dt
from decimal import Decimal

from cdp.ingestion.transforms.orders import transform


def _row(**over):
    base = {
        "order_id": "O1", "user_id": "U1", "email": "a@x.com", "phone": "1",
        "amount": "42.50", "status": "completed",
        "order_date": "2025-06-17", "event_date": "2025-06-17",
    }
    base.update(over)
    return base


def test_orders_transform(spark):
    rows = [_row(), _row(), _row(order_id="O2", user_id="")]
    out = {r["order_id"]: r for r in transform(spark.createDataFrame(rows)).collect()}
    assert set(out) == {"O1", "O2"}
    assert out["O1"]["amount"] == Decimal("42.50")
    assert out["O1"]["order_date"] == dt.date(2025, 6, 17)
    assert out["O2"]["user_id"] is None
```

Create `tests/ingestion/transforms/test_order_items.py`:
```python
from __future__ import annotations

from decimal import Decimal

from cdp.ingestion.transforms.order_items import transform


def test_order_items_transform(spark):
    rows = [
        {"order_id": "O1", "product_id": "P1", "quantity": "2", "price": "5.00", "event_date": "2025-06-17"},
        {"order_id": "O1", "product_id": "P1", "quantity": "2", "price": "5.00", "event_date": "2025-06-17"},
        {"order_id": "O1", "product_id": "P2", "quantity": "1", "price": "9.99", "event_date": "2025-06-17"},
    ]
    out = {(r["order_id"], r["product_id"]): r for r in transform(spark.createDataFrame(rows)).collect()}
    assert set(out) == {("O1", "P1"), ("O1", "P2")}          # dedup by (order_id, product_id)
    assert out[("O1", "P1")]["quantity"] == 2
    assert out[("O1", "P2")]["price"] == Decimal("9.99")
```

Create `tests/ingestion/transforms/test_email_events.py`:
```python
from __future__ import annotations

import datetime as dt

from cdp.ingestion.transforms.email_events import transform


def _row(**over):
    base = {
        "email": "a@x.com", "campaign_id": "C1", "event_type": "open",
        "timestamp": "2025-08-01 09:00:00", "event_date": "2025-08-01",
    }
    base.update(over)
    return base


def test_email_events_transform(spark):
    rows = [_row(), _row(), _row(event_type="click")]
    out = transform(spark.createDataFrame(rows)).collect()
    assert len(out) == 2                                     # dedup by full business key
    types = {r["event_type"] for r in out}
    assert types == {"open", "click"}
    assert out[0]["timestamp"].__class__ is dt.datetime
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `uv run pytest tests/ingestion/transforms/test_website_events.py tests/ingestion/transforms/test_orders.py tests/ingestion/transforms/test_order_items.py tests/ingestion/transforms/test_email_events.py -v`
Expected: FAIL — `NotImplementedError`.

- [ ] **Step 3: Implement the four event transforms**

Write `src/cdp/ingestion/transforms/website_events.py`:
```python
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from cdp.ingestion.transforms._common import blank_to_null


def transform(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("event_id"),
        F.col("anonymous_id"),
        F.col("device_id"),
        F.col("session_id"),
        F.col("event_type"),
        blank_to_null("product_id").alias("product_id"),
        F.col("timestamp").cast("timestamp").alias("timestamp"),
        F.col("utm_source"),
        F.col("utm_medium"),
        F.col("utm_campaign"),
        blank_to_null("email").alias("email"),
        F.col("event_date").cast("date").alias("event_date"),
    ).dropDuplicates(["event_id"])
```

Write `src/cdp/ingestion/transforms/orders.py`:
```python
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from cdp.ingestion.transforms._common import blank_to_null


def transform(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("order_id"),
        blank_to_null("user_id").alias("user_id"),
        F.col("email"),   # dirty value preserved for identity resolution (#3)
        F.col("phone"),
        F.col("amount").cast("decimal(12,2)").alias("amount"),
        F.col("status"),
        F.col("order_date").cast("date").alias("order_date"),
        F.col("event_date").cast("date").alias("event_date"),
    ).dropDuplicates(["order_id"])
```

Write `src/cdp/ingestion/transforms/order_items.py`:
```python
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("order_id"),
        F.col("product_id"),
        F.col("quantity").cast("int").alias("quantity"),
        F.col("price").cast("decimal(12,2)").alias("price"),
        F.col("event_date").cast("date").alias("event_date"),
    ).dropDuplicates(["order_id", "product_id"])
```

Write `src/cdp/ingestion/transforms/email_events.py`:
```python
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("email"),   # dirty value preserved for identity resolution (#3)
        F.col("campaign_id"),
        F.col("event_type"),
        F.col("timestamp").cast("timestamp").alias("timestamp"),
        F.col("event_date").cast("date").alias("event_date"),
    ).dropDuplicates(["email", "campaign_id", "event_type", "timestamp"])
```

- [ ] **Step 4: Run the tests to verify they pass**

Run: `uv run pytest tests/ingestion/transforms/test_website_events.py tests/ingestion/transforms/test_orders.py tests/ingestion/transforms/test_order_items.py tests/ingestion/transforms/test_email_events.py -v`
Expected: PASS (4 tests).

- [ ] **Step 5: Run the registry test now that real transforms exist**

Run: `uv run pytest tests/ingestion/test_config.py -v`
Expected: PASS (4 tests).

- [ ] **Step 6: Commit**

```bash
git add src/cdp/ingestion/transforms/website_events.py src/cdp/ingestion/transforms/orders.py src/cdp/ingestion/transforms/order_items.py src/cdp/ingestion/transforms/email_events.py tests/ingestion/transforms/test_website_events.py tests/ingestion/transforms/test_orders.py tests/ingestion/transforms/test_order_items.py tests/ingestion/transforms/test_email_events.py
git commit -m "feat(ingestion): event transforms (website_events, orders, order_items, email_events)"
```

---

## Task 5: Data-quality checks

Pure assertions on DataFrames, raising `DataQualityError`. Unit-tested on small DataFrames; the DAG's `dq_checks` task (Task 10) reads `staging.*` back via JDBC and calls them.

**Files:**
- Create: `src/cdp/ingestion/dq.py`
- Test: `tests/ingestion/test_dq.py`

- [ ] **Step 1: Write the failing test**

Create `tests/ingestion/test_dq.py`:
```python
from __future__ import annotations

import pytest

from cdp.ingestion.dq import (
    DataQualityError,
    check_no_negative,
    check_row_count_positive,
    check_subset,
    check_unique_key,
    check_values_in,
)


def test_row_count_positive(spark):
    df = spark.createDataFrame([{"a": "1"}])
    check_row_count_positive(df, "orders")  # no raise
    with pytest.raises(DataQualityError):
        check_row_count_positive(spark.createDataFrame([], "a string"), "orders")


def test_unique_key(spark):
    ok = spark.createDataFrame([{"k": "1"}, {"k": "2"}])
    check_unique_key(ok, ["k"], "orders")  # no raise
    dup = spark.createDataFrame([{"k": "1"}, {"k": "1"}])
    with pytest.raises(DataQualityError):
        check_unique_key(dup, ["k"], "orders")


def test_no_negative(spark):
    ok = spark.createDataFrame([{"amount": 1.0}, {"amount": 0.0}])
    check_no_negative(ok, "amount", "orders")  # no raise
    bad = spark.createDataFrame([{"amount": -1.0}])
    with pytest.raises(DataQualityError):
        check_no_negative(bad, "amount", "orders")


def test_values_in(spark):
    ok = spark.createDataFrame([{"event_type": "page_view"}])
    check_values_in(ok, "event_type", {"page_view", "purchase"}, "website_events")
    bad = spark.createDataFrame([{"event_type": "bogus"}])
    with pytest.raises(DataQualityError):
        check_values_in(bad, "event_type", {"page_view", "purchase"}, "website_events")


def test_subset(spark):
    parent = spark.createDataFrame([{"id": "P1"}, {"id": "P2"}])
    child_ok = spark.createDataFrame([{"fk": "P1"}])
    check_subset(child_ok, "fk", parent, "id", "order_items->orders")  # no raise
    child_bad = spark.createDataFrame([{"fk": "P9"}])
    with pytest.raises(DataQualityError):
        check_subset(child_bad, "fk", parent, "id", "order_items->orders")
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `uv run pytest tests/ingestion/test_dq.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'cdp.ingestion.dq'`.

- [ ] **Step 3: Implement the DQ checks**

Create `src/cdp/ingestion/dq.py`:
```python
from __future__ import annotations

from collections.abc import Iterable

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class DataQualityError(Exception):
    """Raised when a staging data-quality invariant is violated."""


def check_row_count_positive(df: DataFrame, label: str) -> None:
    if df.count() == 0:
        raise DataQualityError(f"{label}: expected rows but found 0")


def check_unique_key(df: DataFrame, key: list[str], label: str) -> None:
    total = df.count()
    distinct = df.select(*key).distinct().count()
    if total != distinct:
        raise DataQualityError(
            f"{label}: {total - distinct} duplicate rows for key {key}"
        )


def check_no_negative(df: DataFrame, col: str, label: str) -> None:
    bad = df.filter(F.col(col) < 0).count()
    if bad:
        raise DataQualityError(f"{label}: {bad} rows with negative {col}")


def check_values_in(df: DataFrame, col: str, allowed: Iterable, label: str) -> None:
    bad = df.filter(~F.col(col).isin(list(allowed))).count()
    if bad:
        raise DataQualityError(f"{label}: {bad} rows with {col} outside {set(allowed)}")


def check_subset(
    child: DataFrame, child_col: str, parent: DataFrame, parent_col: str, label: str
) -> None:
    orphans = (
        child.select(F.col(child_col).alias("k")).filter(F.col("k").isNotNull())
        .join(parent.select(F.col(parent_col).alias("k")), "k", "left_anti")
        .count()
    )
    if orphans:
        raise DataQualityError(f"{label}: {orphans} {child_col} values not in {parent_col}")
```

- [ ] **Step 4: Run the test to verify it passes**

Run: `uv run pytest tests/ingestion/test_dq.py -v`
Expected: PASS (5 tests).

- [ ] **Step 5: Commit**

```bash
git add src/cdp/ingestion/dq.py tests/ingestion/test_dq.py
git commit -m "feat(ingestion): data-quality check primitives"
```

---

## Task 6: ClickHouse client wrapper

Thin wrapper over `clickhouse-connect`. No unit test (it is pure I/O against a live server, deferred to the Docker stack per the spec's out-of-scope note). Verified by import + signature.

**Files:**
- Create: `src/cdp/ingestion/clickhouse.py`
- Test: `tests/ingestion/test_clickhouse_import.py`

- [ ] **Step 1: Write the failing import/signature test**

Create `tests/ingestion/test_clickhouse_import.py`:
```python
from __future__ import annotations

import inspect

from cdp.ingestion import clickhouse


def test_public_api_exists():
    for fn in ("get_client", "apply_ddl", "drop_partition", "truncate", "run", "fetch"):
        assert callable(getattr(clickhouse, fn))


def test_drop_partition_signature():
    params = list(inspect.signature(clickhouse.drop_partition).parameters)
    assert params == ["client", "table", "ds"]
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `uv run pytest tests/ingestion/test_clickhouse_import.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'cdp.ingestion.clickhouse'`.

- [ ] **Step 3: Implement the wrapper**

Create `src/cdp/ingestion/clickhouse.py`:
```python
from __future__ import annotations

from pathlib import Path

import clickhouse_connect

from cdp.ingestion import config


def get_client():
    """Return a clickhouse-connect client (no fixed database — tables are fully qualified)."""
    return clickhouse_connect.get_client(
        host=config.CH_HOST,
        port=config.CH_PORT,
        username=config.CH_USER,
        password=config.CH_PASSWORD,
    )


def _statements(sql: str):
    for stmt in sql.split(";"):
        stmt = stmt.strip()
        if stmt:
            yield stmt


def apply_ddl(client, ddl_path: Path) -> None:
    """Execute every ``;``-separated statement in a .sql file or every .sql file in a dir."""
    ddl_path = Path(ddl_path)
    files = sorted(ddl_path.glob("*.sql")) if ddl_path.is_dir() else [ddl_path]
    for f in files:
        for stmt in _statements(f.read_text()):
            client.command(stmt)


def drop_partition(client, table: str, ds: str) -> None:
    """Idempotently drop the partition for date ``ds`` ('YYYY-MM-DD'); partition id = YYYYMMDD."""
    partition = ds.replace("-", "")
    client.command(f"ALTER TABLE {table} DROP PARTITION {partition}")


def truncate(client, table: str) -> None:
    client.command(f"TRUNCATE TABLE IF EXISTS {table}")


def run(client, sql: str) -> None:
    client.command(sql)


def fetch(client, sql: str) -> list:
    return client.query(sql).result_rows
```

- [ ] **Step 4: Run the test to verify it passes**

Run: `uv run pytest tests/ingestion/test_clickhouse_import.py -v`
Expected: PASS (2 tests).

- [ ] **Step 5: Commit**

```bash
git add src/cdp/ingestion/clickhouse.py tests/ingestion/test_clickhouse_import.py
git commit -m "feat(ingestion): clickhouse-connect client wrapper"
```

---

## Task 7: Spark session + JDBC bridge + readers

These three modules are Spark/JDBC glue. The Spark session and readers are unit-testable (no ClickHouse); `jdbc.write_df`/`read_table` are verified by import + URL construction (live behavior deferred to the Docker stack).

**Files:**
- Create: `src/cdp/ingestion/spark.py`
- Create: `src/cdp/ingestion/jdbc.py`
- Create: `src/cdp/ingestion/readers.py`
- Test: `tests/ingestion/test_jdbc.py`
- Test: `tests/ingestion/test_readers.py`

- [ ] **Step 1: Write the failing JDBC url test**

Create `tests/ingestion/test_jdbc.py`:
```python
from __future__ import annotations

from cdp.ingestion import jdbc


def test_jdbc_url_uses_config():
    url = jdbc.jdbc_url("raw")
    assert url.startswith("jdbc:clickhouse://")
    assert url.endswith("/raw")


def test_write_and_read_callable():
    assert callable(jdbc.write_df)
    assert callable(jdbc.read_table)
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `uv run pytest tests/ingestion/test_jdbc.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'cdp.ingestion.jdbc'`.

- [ ] **Step 3: Implement spark.py and jdbc.py**

Create `src/cdp/ingestion/spark.py`:
```python
from __future__ import annotations

from cdp.ingestion import config


def build_spark_session(app_name: str = "cdp-ingestion"):
    """Local-mode SparkSession with the clickhouse-jdbc driver jar attached."""
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master("local[*]")
        .appName(app_name)
        .config("spark.jars", str(config.CLICKHOUSE_JDBC_JAR))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
```

Create `src/cdp/ingestion/jdbc.py`:
```python
from __future__ import annotations

from cdp.ingestion import config

_DRIVER = "com.clickhouse.jdbc.ClickHouseDriver"


def jdbc_url(db: str) -> str:
    return f"jdbc:clickhouse://{config.CH_HOST}:{config.CH_PORT}/{db}"


def _split(table: str) -> tuple[str, str]:
    db, name = table.split(".", 1)
    return db, name


def write_df(df, table: str, mode: str = "append") -> None:
    """Write a Spark DataFrame to a ClickHouse table ('db.table') via the JDBC datasource."""
    db, name = _split(table)
    (
        df.write.format("jdbc")
        .option("url", jdbc_url(db))
        .option("dbtable", name)
        .option("driver", _DRIVER)
        .option("user", config.CH_USER)
        .option("password", config.CH_PASSWORD)
        .mode(mode)
        .save()
    )


def read_table(spark, table: str, predicate: str | None = None):
    """Read a ClickHouse table ('db.table') into a Spark DataFrame, optional WHERE predicate."""
    db, name = _split(table)
    dbtable = f"(SELECT * FROM {name} WHERE {predicate}) AS sub" if predicate else name
    return (
        spark.read.format("jdbc")
        .option("url", jdbc_url(db))
        .option("dbtable", dbtable)
        .option("driver", _DRIVER)
        .option("user", config.CH_USER)
        .option("password", config.CH_PASSWORD)
        .load()
    )
```

- [ ] **Step 4: Run the JDBC test to verify it passes**

Run: `uv run pytest tests/ingestion/test_jdbc.py -v`
Expected: PASS (2 tests).

- [ ] **Step 5: Write the failing readers test**

Create `tests/ingestion/test_readers.py`:
```python
from __future__ import annotations

import csv

from cdp.ingestion import config, readers
from cdp.ingestion.config import Source


def _write_csv(path, header, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerows(rows)


def test_read_snapshot_adds_metadata_and_keeps_strings(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA_RAW", tmp_path)
    _write_csv(tmp_path / "users" / "users.csv", ["true_user_id", "email"], [["U1", "a@x.com"]])
    src = Source("users", False, ("true_user_id",), "users/users.csv", lambda df: df)

    df = readers.read_snapshot(spark, src)
    row = df.collect()[0]
    assert row["true_user_id"] == "U1"
    assert row["_source_file"].endswith("users/users.csv")
    assert row["_batch_id"] == "users-full"
    assert dict(df.dtypes)["true_user_id"] == "string"


def test_read_partition_adds_event_date(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA_RAW", tmp_path)
    path = tmp_path / "website_events" / "events_2025-06-17.csv"
    _write_csv(path, ["event_id"], [["E1"], ["E2"]])
    src = Source("website_events", True, ("event_id",), "website_events/events_{date}.csv", lambda df: df)

    df = readers.read_partition(spark, src, "2025-06-17")
    rows = df.collect()
    assert len(rows) == 2
    assert str(rows[0]["event_date"]) == "2025-06-17"
    assert rows[0]["_batch_id"] == "website_events-2025-06-17"
    assert dict(df.dtypes)["event_date"] == "date"
```

- [ ] **Step 6: Run the readers test to verify it fails**

Run: `uv run pytest tests/ingestion/test_readers.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'cdp.ingestion.readers'`.

- [ ] **Step 7: Implement readers.py**

Create `src/cdp/ingestion/readers.py`:
```python
from __future__ import annotations

from pyspark.sql import functions as F

from cdp.ingestion import config
from cdp.ingestion.config import Source


def _read_csv(spark, path):
    # header=True, inferSchema off (default) -> every column read as String.
    return spark.read.option("header", True).csv(str(path))


def read_snapshot(spark, src: Source):
    path = config.source_file(src)
    df = _read_csv(spark, path)
    return df.withColumn("_source_file", F.lit(str(path))).withColumn(
        "_batch_id", F.lit(f"{src.name}-full")
    )


def read_partition(spark, src: Source, ds: str):
    path = config.source_file(src, ds)
    df = _read_csv(spark, path)
    return (
        df.withColumn("event_date", F.lit(ds).cast("date"))
        .withColumn("_source_file", F.lit(str(path)))
        .withColumn("_batch_id", F.lit(f"{src.name}-{ds}"))
    )
```

- [ ] **Step 8: Run the readers test to verify it passes**

Run: `uv run pytest tests/ingestion/test_readers.py -v`
Expected: PASS (2 tests).

- [ ] **Step 9: Commit**

```bash
git add src/cdp/ingestion/spark.py src/cdp/ingestion/jdbc.py src/cdp/ingestion/readers.py tests/ingestion/test_jdbc.py tests/ingestion/test_readers.py
git commit -m "feat(ingestion): spark session, JDBC bridge, CSV readers"
```

---

## Task 8: Jobs (load_raw, load_staging, load_snapshot)

Thin orchestrators wiring readers → transform → JDBC write with idempotency. Tested by monkeypatching the collaborator modules and asserting call order (drop/truncate happens before write) — no live services needed.

**Files:**
- Create: `src/cdp/ingestion/jobs/__init__.py`
- Create: `src/cdp/ingestion/jobs/load_raw.py`
- Create: `src/cdp/ingestion/jobs/load_staging.py`
- Create: `src/cdp/ingestion/jobs/load_snapshot.py`
- Test: `tests/ingestion/test_jobs.py`

- [ ] **Step 1: Write the failing jobs test**

Create `tests/ingestion/test_jobs.py`:
```python
from __future__ import annotations

from cdp.ingestion import clickhouse, jdbc, readers
from cdp.ingestion.config import Source
from cdp.ingestion.jobs import load_raw, load_staging, load_snapshot

SENTINEL = object()


def _src(partitioned=True):
    return Source("website_events", partitioned, ("event_id",),
                  "website_events/events_{date}.csv", lambda df: ("transformed", df))


def test_load_raw_drops_partition_before_write(monkeypatch):
    calls = []
    monkeypatch.setattr(readers, "read_partition", lambda spark, src, ds: SENTINEL)
    monkeypatch.setattr(clickhouse, "drop_partition", lambda c, t, ds: calls.append(("drop", t, ds)))
    monkeypatch.setattr(jdbc, "write_df", lambda df, t, mode="append": calls.append(("write", t, df)))

    load_raw.load_raw(_src(), "2025-06-17", spark=None, client=None)

    assert calls == [
        ("drop", "raw.website_events", "2025-06-17"),
        ("write", "raw.website_events", SENTINEL),
    ]


def test_load_staging_reads_raw_transforms_then_writes(monkeypatch):
    calls = []
    monkeypatch.setattr(jdbc, "read_table",
                        lambda spark, table, predicate=None: calls.append(("read", table, predicate)) or SENTINEL)
    monkeypatch.setattr(clickhouse, "drop_partition", lambda c, t, ds: calls.append(("drop", t, ds)))
    monkeypatch.setattr(jdbc, "write_df", lambda df, t, mode="append": calls.append(("write", t, df)))

    load_staging.load_staging(_src(), "2025-06-17", spark=None, client=None)

    assert calls == [
        ("read", "raw.website_events", "event_date = '2025-06-17'"),
        ("drop", "staging.website_events", "2025-06-17"),
        ("write", "staging.website_events", ("transformed", SENTINEL)),
    ]


def test_load_snapshot_truncates_both_layers(monkeypatch):
    calls = []
    monkeypatch.setattr(readers, "read_snapshot", lambda spark, src: SENTINEL)
    monkeypatch.setattr(jdbc, "read_table", lambda spark, table, predicate=None: SENTINEL)
    monkeypatch.setattr(clickhouse, "truncate", lambda c, t: calls.append(("truncate", t)))
    monkeypatch.setattr(jdbc, "write_df", lambda df, t, mode="append": calls.append(("write", t)))

    load_snapshot.load_snapshot(_src(partitioned=False), spark=None, client=None)

    assert calls == [
        ("truncate", "raw.website_events"),
        ("write", "raw.website_events"),
        ("truncate", "staging.website_events"),
        ("write", "staging.website_events"),
    ]
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `uv run pytest tests/ingestion/test_jobs.py -v`
Expected: FAIL with `ModuleNotFoundError: No module named 'cdp.ingestion.jobs'`.

- [ ] **Step 3: Implement the jobs**

Create `src/cdp/ingestion/jobs/__init__.py` (empty file).

Create `src/cdp/ingestion/jobs/load_raw.py`:
```python
from __future__ import annotations

from cdp.ingestion import clickhouse, jdbc, readers
from cdp.ingestion.config import Source


def load_raw(src: Source, ds: str, spark, client) -> None:
    """CSV partition -> raw.<src> for date ``ds`` (drop partition, then insert)."""
    df = readers.read_partition(spark, src, ds)
    clickhouse.drop_partition(client, src.raw_table, ds)
    jdbc.write_df(df, src.raw_table, "append")
```

Create `src/cdp/ingestion/jobs/load_staging.py`:
```python
from __future__ import annotations

from cdp.ingestion import clickhouse, jdbc
from cdp.ingestion.config import Source


def load_staging(src: Source, ds: str, spark, client) -> None:
    """raw.<src> (date ``ds``) -> transform -> staging.<src> (drop partition, then insert)."""
    raw_df = jdbc.read_table(spark, src.raw_table, predicate=f"event_date = '{ds}'")
    stg_df = src.transform(raw_df)
    clickhouse.drop_partition(client, src.staging_table, ds)
    jdbc.write_df(stg_df, src.staging_table, "append")
```

Create `src/cdp/ingestion/jobs/load_snapshot.py`:
```python
from __future__ import annotations

from cdp.ingestion import clickhouse, jdbc, readers
from cdp.ingestion.config import Source


def load_snapshot(src: Source, spark, client) -> None:
    """Snapshot CSV -> raw.<src> -> transform -> staging.<src>, both via truncate + reload."""
    raw_df = readers.read_snapshot(spark, src)
    clickhouse.truncate(client, src.raw_table)
    jdbc.write_df(raw_df, src.raw_table, "append")

    reloaded = jdbc.read_table(spark, src.raw_table)
    stg_df = src.transform(reloaded)
    clickhouse.truncate(client, src.staging_table)
    jdbc.write_df(stg_df, src.staging_table, "append")
```

- [ ] **Step 4: Run the test to verify it passes**

Run: `uv run pytest tests/ingestion/test_jobs.py -v`
Expected: PASS (3 tests).

- [ ] **Step 5: Commit**

```bash
git add src/cdp/ingestion/jobs tests/ingestion/test_jobs.py
git commit -m "feat(ingestion): load_raw / load_staging / load_snapshot jobs"
```

---

## Task 9: DDL SQL files

Versioned `CREATE ... IF NOT EXISTS` DDL applied by `init_schema`. 1 databases file + 8 raw + 8 staging.

**Files:**
- Create: `sql/ddl/databases.sql`
- Create: `sql/ddl/raw/{users,products,leads,campaigns,website_events,orders,order_items,email_events}.sql`
- Create: `sql/ddl/staging/{users,products,leads,campaigns,website_events,orders,order_items,email_events}.sql`
- Test: `tests/ingestion/test_ddl.py`

- [ ] **Step 1: Write the failing DDL coverage test**

Create `tests/ingestion/test_ddl.py`:
```python
from __future__ import annotations

from pathlib import Path

from cdp.ingestion.config import SOURCES

DDL = Path("sql/ddl")


def test_databases_ddl_exists():
    text = (DDL / "databases.sql").read_text()
    assert "CREATE DATABASE IF NOT EXISTS raw" in text
    assert "CREATE DATABASE IF NOT EXISTS staging" in text


def test_one_raw_and_staging_file_per_source():
    for name in SOURCES:
        assert (DDL / "raw" / f"{name}.sql").exists()
        assert (DDL / "staging" / f"{name}.sql").exists()


def test_partitioned_tables_declare_event_date():
    for name, src in SOURCES.items():
        if src.partitioned:
            for layer in ("raw", "staging"):
                text = (DDL / layer / f"{name}.sql").read_text()
                assert "PARTITION BY toYYYYMMDD(event_date)" in text


def test_raw_tables_carry_metadata_columns():
    for name in SOURCES:
        text = (DDL / "raw" / f"{name}.sql").read_text()
        assert "_source_file" in text and "_batch_id" in text and "_loaded_at" in text
```

- [ ] **Step 2: Run the test to verify it fails**

Run: `uv run pytest tests/ingestion/test_ddl.py -v`
Expected: FAIL with `FileNotFoundError` for `sql/ddl/databases.sql`.

- [ ] **Step 3: Write the databases DDL**

Create `sql/ddl/databases.sql`:
```sql
CREATE DATABASE IF NOT EXISTS raw;
CREATE DATABASE IF NOT EXISTS staging;
```

- [ ] **Step 4: Write the raw-layer DDL (8 files)**

All raw columns are `String`; partitioned tables add `event_date Date`; every table carries the three metadata columns.

Create `sql/ddl/raw/users.sql`:
```sql
CREATE TABLE IF NOT EXISTS raw.users (
    true_user_id String, first_name String, last_name String,
    email String, phone String, registration_date String,
    channel String, city String, archetype String,
    _source_file String, _loaded_at DateTime DEFAULT now(), _batch_id String
) ENGINE = MergeTree PARTITION BY tuple() ORDER BY (true_user_id);
```

Create `sql/ddl/raw/products.sql`:
```sql
CREATE TABLE IF NOT EXISTS raw.products (
    product_id String, name String, category String, price String,
    _source_file String, _loaded_at DateTime DEFAULT now(), _batch_id String
) ENGINE = MergeTree PARTITION BY tuple() ORDER BY (product_id);
```

Create `sql/ddl/raw/leads.sql`:
```sql
CREATE TABLE IF NOT EXISTS raw.leads (
    lead_id String, email String, phone String, first_name String,
    last_name String, status String, created_date String,
    _source_file String, _loaded_at DateTime DEFAULT now(), _batch_id String
) ENGINE = MergeTree PARTITION BY tuple() ORDER BY (lead_id);
```

Create `sql/ddl/raw/campaigns.sql`:
```sql
CREATE TABLE IF NOT EXISTS raw.campaigns (
    campaign_id String, subject String, channel String, send_date String,
    _source_file String, _loaded_at DateTime DEFAULT now(), _batch_id String
) ENGINE = MergeTree PARTITION BY tuple() ORDER BY (campaign_id);
```

Create `sql/ddl/raw/website_events.sql`:
```sql
CREATE TABLE IF NOT EXISTS raw.website_events (
    event_id String, anonymous_id String, device_id String, session_id String,
    event_type String, product_id String, timestamp String,
    utm_source String, utm_medium String, utm_campaign String, email String,
    event_date Date,
    _source_file String, _loaded_at DateTime DEFAULT now(), _batch_id String
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (event_id);
```

Create `sql/ddl/raw/orders.sql`:
```sql
CREATE TABLE IF NOT EXISTS raw.orders (
    order_id String, user_id String, email String, phone String,
    amount String, status String, order_date String,
    event_date Date,
    _source_file String, _loaded_at DateTime DEFAULT now(), _batch_id String
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (order_id);
```

Create `sql/ddl/raw/order_items.sql`:
```sql
CREATE TABLE IF NOT EXISTS raw.order_items (
    order_id String, product_id String, quantity String, price String,
    event_date Date,
    _source_file String, _loaded_at DateTime DEFAULT now(), _batch_id String
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (order_id, product_id);
```

Create `sql/ddl/raw/email_events.sql`:
```sql
CREATE TABLE IF NOT EXISTS raw.email_events (
    email String, campaign_id String, event_type String, timestamp String,
    event_date Date,
    _source_file String, _loaded_at DateTime DEFAULT now(), _batch_id String
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (email, campaign_id, event_type, timestamp);
```

- [ ] **Step 5: Write the staging-layer DDL (8 files)**

Typed/clean columns matching the transform outputs.

Create `sql/ddl/staging/users.sql`:
```sql
CREATE TABLE IF NOT EXISTS staging.users (
    true_user_id String, first_name String, last_name String,
    email Nullable(String), phone Nullable(String), registration_date Date,
    channel LowCardinality(String), city String, archetype LowCardinality(String)
) ENGINE = MergeTree PARTITION BY tuple() ORDER BY (true_user_id);
```

Create `sql/ddl/staging/products.sql`:
```sql
CREATE TABLE IF NOT EXISTS staging.products (
    product_id String, name String,
    category LowCardinality(String), price Decimal(12,2)
) ENGINE = MergeTree PARTITION BY tuple() ORDER BY (product_id);
```

Create `sql/ddl/staging/leads.sql`:
```sql
CREATE TABLE IF NOT EXISTS staging.leads (
    lead_id String, email Nullable(String), phone Nullable(String),
    first_name String, last_name String,
    status LowCardinality(String), created_date Date
) ENGINE = MergeTree PARTITION BY tuple() ORDER BY (lead_id);
```

Create `sql/ddl/staging/campaigns.sql`:
```sql
CREATE TABLE IF NOT EXISTS staging.campaigns (
    campaign_id String, subject String,
    channel LowCardinality(String), send_date Date
) ENGINE = MergeTree PARTITION BY tuple() ORDER BY (campaign_id);
```

Create `sql/ddl/staging/website_events.sql`:
```sql
CREATE TABLE IF NOT EXISTS staging.website_events (
    event_id String, anonymous_id String, device_id String, session_id String,
    event_type LowCardinality(String), product_id Nullable(String),
    timestamp DateTime, utm_source LowCardinality(String),
    utm_medium LowCardinality(String), utm_campaign String, email Nullable(String),
    event_date Date
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (event_id);
```

Create `sql/ddl/staging/orders.sql`:
```sql
CREATE TABLE IF NOT EXISTS staging.orders (
    order_id String, user_id Nullable(String), email String, phone String,
    amount Decimal(12,2), status LowCardinality(String),
    order_date Date, event_date Date
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (order_id);
```

Create `sql/ddl/staging/order_items.sql`:
```sql
CREATE TABLE IF NOT EXISTS staging.order_items (
    order_id String, product_id String,
    quantity UInt32, price Decimal(12,2), event_date Date
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (order_id, product_id);
```

Create `sql/ddl/staging/email_events.sql`:
```sql
CREATE TABLE IF NOT EXISTS staging.email_events (
    email String, campaign_id String,
    event_type LowCardinality(String), timestamp DateTime, event_date Date
) ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_date) ORDER BY (email, campaign_id, event_type, timestamp);
```

- [ ] **Step 6: Run the test to verify it passes**

Run: `uv run pytest tests/ingestion/test_ddl.py -v`
Expected: PASS (4 tests).

- [ ] **Step 7: Commit**

```bash
git add sql/ddl tests/ingestion/test_ddl.py
git commit -m "feat(ingestion): raw + staging DDL for all 8 sources"
```

---

## Task 10: Airflow DAG

Thin DAG that iterates `SOURCES` and calls the jobs. Each task builds its own short-lived Spark session + ClickHouse client. The DAG-parse test is guarded with `importorskip("airflow")` so it runs in the container (where Airflow is installed) and is skipped on a bare local env.

**Files:**
- Create: `dags/cdp_ingestion.py`
- Test: `tests/ingestion/test_dag.py`

- [ ] **Step 1: Write the failing DAG-parse test**

Create `tests/ingestion/test_dag.py`:
```python
from __future__ import annotations

import pytest

pytest.importorskip("airflow")

from airflow.models import DagBag


def test_dag_imports_without_errors():
    dagbag = DagBag(dag_folder="dags", include_examples=False)
    assert dagbag.import_errors == {}
    dag = dagbag.get_dag("cdp_ingestion")
    assert dag is not None


def test_dag_has_expected_tasks():
    dag = DagBag(dag_folder="dags", include_examples=False).get_dag("cdp_ingestion")
    task_ids = set(dag.task_ids)
    assert "init_schema" in task_ids
    assert "dq_checks" in task_ids
    for name in ("website_events", "orders", "order_items", "email_events"):
        assert f"raw_{name}" in task_ids
        assert f"stg_{name}" in task_ids
    for name in ("users", "products", "leads", "campaigns"):
        assert f"snapshot_{name}" in task_ids
```

- [ ] **Step 2: Run the test to verify it fails or skips**

Run: `uv run pytest tests/ingestion/test_dag.py -v`
Expected: SKIP locally (no `airflow` installed) — that is the expected local outcome. If `airflow` is installed it FAILS with "Dag 'cdp_ingestion' not found".

- [ ] **Step 3: Implement the DAG**

Create `dags/cdp_ingestion.py`:
```python
from __future__ import annotations

import datetime as dt

from airflow import DAG
from airflow.operators.python import PythonOperator

from cdp.ingestion import clickhouse
from cdp.ingestion.config import SOURCES
from cdp.ingestion.jobs import load_raw, load_snapshot, load_staging
from cdp.ingestion.spark import build_spark_session

SNAPSHOTS = [n for n, s in SOURCES.items() if not s.partitioned]
PARTITIONED = [n for n, s in SOURCES.items() if s.partitioned]


def _init_schema():
    from pathlib import Path

    client = clickhouse.get_client()
    clickhouse.apply_ddl(client, Path("/opt/airflow/sql/ddl/databases.sql"))
    clickhouse.apply_ddl(client, Path("/opt/airflow/sql/ddl/raw"))
    clickhouse.apply_ddl(client, Path("/opt/airflow/sql/ddl/staging"))


def _snapshot(name: str):
    spark = build_spark_session(f"snapshot_{name}")
    try:
        load_snapshot.load_snapshot(SOURCES[name], spark, clickhouse.get_client())
    finally:
        spark.stop()


def _raw(name: str, ds: str):
    spark = build_spark_session(f"raw_{name}")
    try:
        load_raw.load_raw(SOURCES[name], ds, spark, clickhouse.get_client())
    finally:
        spark.stop()


def _staging(name: str, ds: str):
    spark = build_spark_session(f"stg_{name}")
    try:
        load_staging.load_staging(SOURCES[name], ds, spark, clickhouse.get_client())
    finally:
        spark.stop()


def _dq_checks(ds: str):
    from cdp.ingestion import dq, jdbc

    spark = build_spark_session("dq_checks")
    try:
        orders = jdbc.read_table(spark, "staging.orders", predicate=f"event_date = '{ds}'")
        items = jdbc.read_table(spark, "staging.order_items", predicate=f"event_date = '{ds}'")
        events = jdbc.read_table(spark, "staging.website_events", predicate=f"event_date = '{ds}'")

        dq.check_unique_key(orders, ["order_id"], "staging.orders")
        dq.check_no_negative(orders, "amount", "staging.orders")
        dq.check_subset(items, "order_id", orders, "order_id", "order_items->orders")
        dq.check_values_in(
            events, "event_type",
            {"page_view", "product_view", "add_to_cart", "checkout", "purchase"},
            "staging.website_events",
        )
    finally:
        spark.stop()


with DAG(
    dag_id="cdp_ingestion",
    schedule="@daily",
    start_date=dt.datetime(2025, 6, 17),
    end_date=dt.datetime(2026, 6, 17),
    catchup=True,
    max_active_runs=4,
    default_args={"retries": 1},
    tags=["cdp", "ingestion"],
) as dag:
    init_schema = PythonOperator(task_id="init_schema", python_callable=_init_schema)

    snapshot_tasks = [
        PythonOperator(task_id=f"snapshot_{n}", python_callable=_snapshot, op_args=[n])
        for n in SNAPSHOTS
    ]

    raw_tasks = {
        n: PythonOperator(
            task_id=f"raw_{n}", python_callable=_raw, op_args=[n], op_kwargs={"ds": "{{ ds }}"}
        )
        for n in PARTITIONED
    }
    stg_tasks = {
        n: PythonOperator(
            task_id=f"stg_{n}", python_callable=_staging, op_args=[n], op_kwargs={"ds": "{{ ds }}"}
        )
        for n in PARTITIONED
    }

    dq_checks = PythonOperator(
        task_id="dq_checks", python_callable=_dq_checks, op_kwargs={"ds": "{{ ds }}"}
    )

    init_schema >> snapshot_tasks
    for n in PARTITIONED:
        snapshot_tasks >> raw_tasks[n] >> stg_tasks[n] >> dq_checks
```

- [ ] **Step 4: Run the test to verify it passes (or skips locally)**

Run: `uv run pytest tests/ingestion/test_dag.py -v`
Expected: SKIP locally (Airflow not installed). The real PASS is verified in Task 13 once the stack is up (`make` parses the DAG via the scheduler).

- [ ] **Step 5: Commit**

```bash
git add dags/cdp_ingestion.py tests/ingestion/test_dag.py
git commit -m "feat(ingestion): cdp_ingestion Airflow DAG"
```

---

## Task 11: Custom Airflow image + jar download script

**Files:**
- Create: `docker/airflow/Dockerfile`
- Create: `scripts/download_jars.sh`
- Modify: `.gitignore`

- [ ] **Step 1: Write the jar download script**

Create `scripts/download_jars.sh`:
```bash
#!/usr/bin/env bash
set -euo pipefail

JAR_VERSION="0.6.5"
JAR_NAME="clickhouse-jdbc-${JAR_VERSION}-all.jar"
JAR_URL="https://repo1.maven.org/maven2/com/clickhouse/clickhouse-jdbc/${JAR_VERSION}/${JAR_NAME}"
DEST_DIR="$(dirname "$0")/../jars"

mkdir -p "${DEST_DIR}"
if [ -f "${DEST_DIR}/${JAR_NAME}" ]; then
    echo "Already present: ${DEST_DIR}/${JAR_NAME}"
    exit 0
fi
echo "Downloading ${JAR_URL}"
curl -fSL "${JAR_URL}" -o "${DEST_DIR}/${JAR_NAME}"
echo "Saved to ${DEST_DIR}/${JAR_NAME}"
```

- [ ] **Step 2: Make it executable**

Run: `chmod +x scripts/download_jars.sh`
Expected: exit 0.

- [ ] **Step 3: Write the custom Airflow Dockerfile**

Create `docker/airflow/Dockerfile`:
```dockerfile
FROM apache/airflow:2.10.5-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow
RUN pip install --no-cache-dir "pyspark==3.5.3" "clickhouse-connect>=0.8,<0.9"
```

- [ ] **Step 4: Ignore the downloaded jar**

Edit `.gitignore`, append:
```
# Downloaded JDBC drivers
/jars/
```

- [ ] **Step 5: Download the jar to verify the script works**

Run: `./scripts/download_jars.sh`
Expected: `jars/clickhouse-jdbc-0.6.5-all.jar` exists (a multi-MB file). Verify with `ls -lh jars/`.

- [ ] **Step 6: Commit**

```bash
git add docker/airflow/Dockerfile scripts/download_jars.sh .gitignore
git commit -m "feat(ingestion): custom Airflow image + clickhouse-jdbc download script"
```

---

## Task 12: docker-compose wiring

Switch Airflow services to the custom image, mount code/sql/data/jars, add ClickHouse persistence + the env the `cdp` package reads.

**Files:**
- Modify: `docker-compose.yml`

- [ ] **Step 1: Rewrite docker-compose.yml**

Replace the whole file with:
```yaml
x-airflow-common: &airflow-common
  build:
    context: .
    dockerfile: docker/airflow/Dockerfile
  environment: &airflow-env
    AIRFLOW__CORE__EXECUTOR: LocalExecutor
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
    AIRFLOW__CORE__LOAD_EXAMPLES: "false"
    PYTHONPATH: /opt/airflow/src
    CLICKHOUSE_HOST: clickhouse
    CLICKHOUSE_PORT: "8123"
    CLICKHOUSE_USER: default
    CLICKHOUSE_PASSWORD: password
    CDP_DATA_RAW: /opt/airflow/data/raw
    CDP_JARS_DIR: /opt/airflow/jars
  volumes:
    - ./dags:/opt/airflow/dags
    - ./src:/opt/airflow/src
    - ./sql:/opt/airflow/sql
    - ./data:/opt/airflow/data
    - ./jars:/opt/airflow/jars
  depends_on:
    - postgres

services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
      POSTGRES_DB: airflow
    ports:
      - "5432:5432"

  airflow-init:
    <<: *airflow-common
    depends_on:
      - postgres
    command: >
      bash -c "
      airflow db migrate &&
      airflow users create
      --username admin --password admin
      --firstname Admin --lastname User
      --role Admin --email admin@example.com
      "

  airflow-webserver:
    <<: *airflow-common
    depends_on:
      - postgres
      - airflow-init
    ports:
      - "8080:8080"
    command: webserver

  airflow-scheduler:
    <<: *airflow-common
    depends_on:
      - postgres
      - airflow-init
    command: scheduler

  clickhouse:
    image: clickhouse/clickhouse-server:24.8
    ports:
      - "8123:8123"
      - "9000:9000"
    environment:
      CLICKHOUSE_DB: default
      CLICKHOUSE_USER: default
      CLICKHOUSE_PASSWORD: password
    volumes:
      - ./.clickhouse:/var/lib/clickhouse
    ulimits:
      nofile:
        soft: 262144
        hard: 262144
```

- [ ] **Step 2: Ignore the ClickHouse data dir**

Edit `.gitignore`, append:
```
# ClickHouse persisted data
/.clickhouse/
```

- [ ] **Step 3: Validate the compose file parses**

Run: `docker compose config >/dev/null && echo OK`
Expected: `OK` (no YAML/compose schema errors).

- [ ] **Step 4: Commit**

```bash
git add docker-compose.yml .gitignore
git commit -m "feat(ingestion): docker-compose stack (custom Airflow image, mounts, CH persistence)"
```

---

## Task 13: Makefile + end-to-end smoke verification

**Files:**
- Create: `Makefile`

- [ ] **Step 1: Write the Makefile**

Create `Makefile`:
```makefile
.PHONY: up down init gen jars test

jars:
	./scripts/download_jars.sh

gen:
	uv run python -m cdp.datagen.generate --out data/raw --scale 0.02

up: jars
	docker compose up -d --build

down:
	docker compose down

init:
	docker compose exec airflow-scheduler airflow tasks test cdp_ingestion init_schema 2025-06-17

test:
	uv run pytest
```

- [ ] **Step 2: Run the full local unit suite**

Run: `uv run pytest tests/ingestion -v`
Expected: all transform/dq/jobs/config/ddl/readers/jdbc tests PASS; `test_dag.py` SKIPPED (Airflow not installed locally).

- [ ] **Step 3: Bring up the stack and smoke-test the pipeline**

Run:
```bash
make jars
make gen
make up
```
Then wait for services, confirm the DAG parsed without errors, and trigger one date:
```bash
docker compose exec airflow-scheduler airflow dags list-import-errors
docker compose exec airflow-scheduler airflow dags test cdp_ingestion 2025-06-17
```
Expected: `list-import-errors` prints no errors; `dags test` runs `init_schema → snapshots → raw_* → stg_* → dq_checks` to success for 2025-06-17.

- [ ] **Step 4: Verify data landed in ClickHouse**

Run:
```bash
docker compose exec clickhouse clickhouse-client --password password --query "SELECT count() FROM staging.website_events WHERE event_date = '2025-06-17'"
docker compose exec clickhouse clickhouse-client --password password --query "SELECT count() FROM staging.users"
```
Expected: both counts > 0.

- [ ] **Step 5: Tear down**

Run: `make down`
Expected: stack stops cleanly.

- [ ] **Step 6: Commit**

```bash
git add Makefile
git commit -m "feat(ingestion): Makefile (up/down/init/gen/jars/test)"
```

---

## Task 14: README — how to run ingestion

**Files:**
- Modify: `README.md`

- [ ] **Step 1: Read the current README**

Run: `cat README.md` to see the existing "Data Generator (sub-project #1)" section so the new section matches its style.

- [ ] **Step 2: Append the ingestion section**

Add to `README.md` (after the Data Generator section):
```markdown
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
```

- [ ] **Step 3: Commit**

```bash
git add README.md
git commit -m "docs: how to run the ingestion pipeline"
```

---

## Final verification

- [ ] Run the complete suite once more: `uv run pytest -v`
  Expected: all datagen + ingestion tests PASS; only `test_dag.py` SKIPPED locally.
- [ ] Confirm no stray stub remains: `grep -rn "raise NotImplementedError" src/cdp/ingestion` returns nothing.
- [ ] Update memory: mark sub-project #2 (Ingestion) status in `cdp-mvp-roadmap.md` once merged.
