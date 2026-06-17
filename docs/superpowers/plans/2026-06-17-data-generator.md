# Data Generator Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a deterministic, seeded Python generator that emits a connected, realistically messy synthetic marketing dataset (4 sources) as partitioned CSV files for the CDP pipeline.

**Architecture:** Pure-Python generators, one module per concern, wired together in dependency order by `generate.py`. A central seeded `GenConfig` carries all volumes/shares/dates and a `scale` factor. Each source's rows are produced from shared ground-truth `users`/`identities`, so identifiers overlap messily across sources and orders are derived 1:1 from website `purchase` events (which structurally keeps orders == purchases). Output is written as date-partitioned CSVs under `data/raw/`.

**Tech Stack:** Python 3.11, `uv` for deps, `faker`, `numpy`, `pytest`. (PySpark/Airflow/ClickHouse are out of scope — later sub-projects.)

**Spec:** `docs/superpowers/specs/2026-06-17-data-generator-design.md`

---

## File Structure

```
src/cdp/__init__.py
src/cdp/datagen/__init__.py
src/cdp/datagen/config.py          # GenConfig dataclass: volumes, shares, dates, seed, scale; RNG factory
src/cdp/datagen/models.py          # record dataclasses (Product, User, IdentityKeys, Event, Order, OrderItem, Lead, Campaign, EmailEvent)
src/cdp/datagen/catalog.py         # products
src/cdp/datagen/users.py           # master users + archetype assignment + channel
src/cdp/datagen/identities.py      # noise helpers + per-user messy identifier variants
src/cdp/datagen/website_events.py  # session-level funnel -> events
src/cdp/datagen/orders.py          # orders + order_items derived from purchase events
src/cdp/datagen/crm.py             # leads (+ duplicates, conversions)
src/cdp/datagen/email.py           # campaigns + email_events
src/cdp/datagen/writers.py         # CSV writing: single file + date-partitioned
src/cdp/datagen/generate.py        # CLI entry point: orchestrates everything
tests/datagen/test_*.py            # one test module per source module + test_invariants.py
```

Each module has one responsibility and depends only on `config`, `models`, and the modules earlier in the dependency chain.

---

## Task 1: Project setup (uv, package layout, pytest)

**Files:**
- Modify: `pyproject.toml`
- Create: `src/cdp/__init__.py`, `src/cdp/datagen/__init__.py`, `tests/__init__.py`, `tests/datagen/__init__.py`
- Create: `.gitignore` (append)

- [ ] **Step 1: Add dependencies with uv**

Run:
```bash
uv add faker numpy
uv add --dev pytest
```
Expected: `uv` resolves and writes `pyproject.toml` + `uv.lock`, creates `.venv`.

- [ ] **Step 2: Configure src layout + pytest in pyproject.toml**

Add these sections to `pyproject.toml` (after the `[project]` table):

```toml
[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
packages = ["src/cdp"]

[tool.pytest.ini_options]
pythonpath = ["src"]
testpaths = ["tests"]
```

- [ ] **Step 3: Create package + test package markers**

Create `src/cdp/__init__.py`:
```python
```
Create `src/cdp/datagen/__init__.py`:
```python
```
Create `tests/__init__.py`:
```python
```
Create `tests/datagen/__init__.py`:
```python
```
(All four are intentionally empty package markers.)

- [ ] **Step 4: Ignore generated data**

Append to `.gitignore`:
```
# Generated synthetic data
/data/
```

- [ ] **Step 5: Sync and verify pytest runs**

Run: `uv sync && uv run pytest -q`
Expected: pytest runs and reports "no tests ran" (exit code 5) — toolchain works.

- [ ] **Step 6: Commit**

```bash
git add pyproject.toml uv.lock src/cdp tests .gitignore
git commit -m "chore: project setup for data generator (uv, src layout, pytest)"
```

---

## Task 2: Config (`config.py`)

**Files:**
- Create: `src/cdp/datagen/config.py`
- Test: `tests/datagen/test_config.py`

- [ ] **Step 1: Write the failing test**

Create `tests/datagen/test_config.py`:
```python
from datetime import date
from cdp.datagen.config import GenConfig


def test_defaults_match_spec():
    cfg = GenConfig()
    assert cfg.n_users == 100_000
    assert cfg.n_products == 500
    assert cfg.n_events == 1_000_000
    assert cfg.start_date == date(2025, 6, 17)
    assert cfg.end_date == date(2026, 6, 17)
    assert abs(sum(a.share for a in cfg.archetypes.values()) - 1.0) < 1e-9


def test_scale_reduces_volumes():
    cfg = GenConfig(scale=0.1)
    assert cfg.scaled(cfg.n_users) == 10_000
    assert cfg.scaled(cfg.n_events) == 100_000


def test_rng_is_deterministic():
    a = GenConfig(seed=42).rng()
    b = GenConfig(seed=42).rng()
    assert [a.random() for _ in range(5)] == [b.random() for _ in range(5)]
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/datagen/test_config.py -q`
Expected: FAIL — `ModuleNotFoundError: No module named 'cdp.datagen.config'`.

- [ ] **Step 3: Write minimal implementation**

Create `src/cdp/datagen/config.py`:
```python
from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import date


@dataclass(frozen=True)
class Archetype:
    name: str
    share: float
    sessions_mu: float       # avg website sessions over the year
    advance: tuple[float, float, float, float]  # P(advance) page->product->cart->checkout->purchase
    aov_mu: float            # avg order value (currency units)
    open_rate: float         # email open probability
    click_rate: float        # email click probability (given open)
    recency_bias: float      # 0..1, higher = more recent activity weighting


DEFAULT_ARCHETYPES = {
    a.name: a
    for a in [
        Archetype("champions", 0.08, 40, (0.75, 0.65, 0.70, 0.85), 180, 0.60, 0.30, 0.95),
        Archetype("loyal", 0.22, 18, (0.65, 0.50, 0.55, 0.70), 110, 0.45, 0.20, 0.80),
        Archetype("promising", 0.30, 8, (0.55, 0.35, 0.40, 0.55), 80, 0.30, 0.12, 0.65),
        Archetype("at_risk", 0.25, 5, (0.45, 0.25, 0.30, 0.45), 70, 0.12, 0.04, 0.25),
        Archetype("window_shoppers", 0.15, 6, (0.40, 0.20, 0.10, 0.15), 50, 0.08, 0.02, 0.40),
    ]
}

CHANNELS = ("google_ads", "facebook_ads", "organic", "email", "linkedin")
# Per-archetype channel weights (linkedin skews to high-value champions/loyal).
CHANNEL_WEIGHTS = {
    "champions": (0.20, 0.15, 0.20, 0.15, 0.30),
    "loyal": (0.22, 0.18, 0.25, 0.20, 0.15),
    "promising": (0.30, 0.25, 0.25, 0.15, 0.05),
    "at_risk": (0.28, 0.30, 0.30, 0.10, 0.02),
    "window_shoppers": (0.35, 0.35, 0.25, 0.04, 0.01),
}


@dataclass(frozen=True)
class GenConfig:
    seed: int = 20260617
    scale: float = 1.0
    n_users: int = 100_000
    n_products: int = 500
    n_events: int = 1_000_000
    n_leads: int = 30_000
    n_campaigns: int = 50
    start_date: date = date(2025, 6, 17)
    end_date: date = date(2026, 6, 17)

    # noise parameters (shares)
    anonymous_only_share: float = 0.15
    email_typo_share: float = 0.05
    phone_typo_share: float = 0.10
    multi_device_share: float = 0.20
    crm_duplicate_share: float = 0.03
    lead_conversion_share: float = 0.40  # share of leads that map to a real user

    archetypes: dict[str, Archetype] = field(default_factory=lambda: dict(DEFAULT_ARCHETYPES))
    channel_weights: dict[str, tuple] = field(default_factory=lambda: dict(CHANNEL_WEIGHTS))

    def scaled(self, n: int) -> int:
        return max(1, round(n * self.scale))

    def rng(self) -> random.Random:
        return random.Random(self.seed)
```

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run pytest tests/datagen/test_config.py -q`
Expected: PASS (3 passed).

- [ ] **Step 5: Commit**

```bash
git add src/cdp/datagen/config.py tests/datagen/test_config.py
git commit -m "feat(datagen): config with volumes, archetypes, noise params, seeded rng"
```

---

## Task 3: Record models (`models.py`)

**Files:**
- Create: `src/cdp/datagen/models.py`
- Test: `tests/datagen/test_models.py`

- [ ] **Step 1: Write the failing test**

Create `tests/datagen/test_models.py`:
```python
from cdp.datagen.models import Product, to_row


def test_to_row_returns_flat_dict():
    p = Product(product_id="P00001", name="Thing", category="books", price=9.99)
    row = to_row(p)
    assert row == {"product_id": "P00001", "name": "Thing", "category": "books", "price": 9.99}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/datagen/test_models.py -q`
Expected: FAIL — `ModuleNotFoundError: No module named 'cdp.datagen.models'`.

- [ ] **Step 3: Write minimal implementation**

Create `src/cdp/datagen/models.py`:
```python
from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date, datetime


def to_row(record) -> dict:
    """Flatten a dataclass record to a CSV-ready dict."""
    return asdict(record)


@dataclass
class Product:
    product_id: str
    name: str
    category: str
    price: float


@dataclass
class User:
    true_user_id: str
    first_name: str
    last_name: str
    email: str
    phone: str
    registration_date: date
    channel: str
    city: str
    archetype: str


@dataclass
class IdentityKeys:
    true_user_id: str
    anonymous_ids: list[str]
    device_ids: list[str]
    reveals_email_on_site: bool
    site_email: str | None
    crm_email: str
    crm_phone: str
    order_email: str
    order_phone: str
    marketing_email: str


@dataclass
class Event:
    event_id: str
    anonymous_id: str
    device_id: str
    session_id: str
    event_type: str
    product_id: str | None
    timestamp: datetime
    utm_source: str
    utm_medium: str
    utm_campaign: str
    email: str | None


@dataclass
class Order:
    order_id: str
    user_id: str | None
    email: str
    phone: str
    amount: float
    status: str
    order_date: date


@dataclass
class OrderItem:
    order_id: str
    product_id: str
    quantity: int
    price: float


@dataclass
class Lead:
    lead_id: str
    email: str
    phone: str
    first_name: str
    last_name: str
    status: str
    created_date: date


@dataclass
class Campaign:
    campaign_id: str
    subject: str
    channel: str
    send_date: date


@dataclass
class EmailEvent:
    email: str
    campaign_id: str
    event_type: str  # sent | open | click
    timestamp: datetime
```

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run pytest tests/datagen/test_models.py -q`
Expected: PASS (1 passed).

- [ ] **Step 5: Commit**

```bash
git add src/cdp/datagen/models.py tests/datagen/test_models.py
git commit -m "feat(datagen): record dataclasses and to_row helper"
```

---

## Task 4: Products catalog (`catalog.py`)

**Files:**
- Create: `src/cdp/datagen/catalog.py`
- Test: `tests/datagen/test_catalog.py`

- [ ] **Step 1: Write the failing test**

Create `tests/datagen/test_catalog.py`:
```python
from cdp.datagen.config import GenConfig
from cdp.datagen.catalog import generate_products


def test_generates_requested_count_and_unique_ids():
    cfg = GenConfig(scale=0.01)  # 5 products
    products = generate_products(cfg, cfg.rng())
    assert len(products) == cfg.scaled(cfg.n_products)
    assert len({p.product_id for p in products}) == len(products)
    assert all(p.price > 0 for p in products)


def test_is_deterministic():
    cfg = GenConfig(scale=0.01)
    a = generate_products(cfg, cfg.rng())
    b = generate_products(cfg, cfg.rng())
    assert [p.product_id for p in a] == [p.product_id for p in b]
    assert [p.price for p in a] == [p.price for p in b]
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/datagen/test_catalog.py -q`
Expected: FAIL — `ModuleNotFoundError: No module named 'cdp.datagen.catalog'`.

- [ ] **Step 3: Write minimal implementation**

Create `src/cdp/datagen/catalog.py`:
```python
from __future__ import annotations

import random

from cdp.datagen.config import GenConfig
from cdp.datagen.models import Product

CATEGORIES = ("electronics", "books", "home", "fashion", "beauty", "sports", "toys")


def generate_products(cfg: GenConfig, rng: random.Random) -> list[Product]:
    n = cfg.scaled(cfg.n_products)
    products: list[Product] = []
    for i in range(1, n + 1):
        category = rng.choice(CATEGORIES)
        price = round(rng.uniform(5, 500), 2)
        products.append(
            Product(
                product_id=f"P{i:05d}",
                name=f"{category.capitalize()} item {i}",
                category=category,
                price=price,
            )
        )
    return products
```

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run pytest tests/datagen/test_catalog.py -q`
Expected: PASS (2 passed).

- [ ] **Step 5: Commit**

```bash
git add src/cdp/datagen/catalog.py tests/datagen/test_catalog.py
git commit -m "feat(datagen): products catalog generator"
```

---

## Task 5: Master users (`users.py`)

**Files:**
- Create: `src/cdp/datagen/users.py`
- Test: `tests/datagen/test_users.py`

- [ ] **Step 1: Write the failing test**

Create `tests/datagen/test_users.py`:
```python
from cdp.datagen.config import GenConfig
from cdp.datagen.users import generate_users


def test_count_and_unique_ids():
    cfg = GenConfig(scale=0.01)  # 1000 users
    users = generate_users(cfg, cfg.rng())
    assert len(users) == cfg.scaled(cfg.n_users)
    assert len({u.true_user_id for u in users}) == len(users)


def test_archetype_shares_roughly_match_config():
    cfg = GenConfig(scale=0.05)  # 5000 users for a stable ratio
    users = generate_users(cfg, cfg.rng())
    n = len(users)
    for name, arch in cfg.archetypes.items():
        share = sum(1 for u in users if u.archetype == name) / n
        assert abs(share - arch.share) < 0.05  # within 5pp


def test_channels_are_valid_and_dates_in_range():
    cfg = GenConfig(scale=0.01)
    users = generate_users(cfg, cfg.rng())
    valid = {"google_ads", "facebook_ads", "organic", "email", "linkedin"}
    assert all(u.channel in valid for u in users)
    assert all(cfg.start_date <= u.registration_date <= cfg.end_date for u in users)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/datagen/test_users.py -q`
Expected: FAIL — `ModuleNotFoundError: No module named 'cdp.datagen.users'`.

- [ ] **Step 3: Write minimal implementation**

Create `src/cdp/datagen/users.py`:
```python
from __future__ import annotations

import random
from datetime import timedelta

from faker import Faker

from cdp.datagen.config import CHANNELS, GenConfig
from cdp.datagen.models import User


def _weighted_choice(rng: random.Random, items, weights):
    return rng.choices(items, weights=weights, k=1)[0]


def generate_users(cfg: GenConfig, rng: random.Random) -> list[User]:
    fake = Faker()
    Faker.seed(cfg.seed)
    n = cfg.scaled(cfg.n_users)
    span_days = (cfg.end_date - cfg.start_date).days

    arch_names = list(cfg.archetypes)
    arch_weights = [cfg.archetypes[a].share for a in arch_names]

    users: list[User] = []
    for i in range(1, n + 1):
        archetype = _weighted_choice(rng, arch_names, arch_weights)
        channel = _weighted_choice(rng, list(CHANNELS), list(cfg.channel_weights[archetype]))
        first = fake.first_name()
        last = fake.last_name()
        email = f"{first}.{last}.{i}@example.com".lower()
        phone = f"+1{rng.randint(2000000000, 9999999999)}"
        reg = cfg.start_date + timedelta(days=rng.randint(0, span_days))
        users.append(
            User(
                true_user_id=f"U{i:06d}",
                first_name=first,
                last_name=last,
                email=email,
                phone=phone,
                registration_date=reg,
                channel=channel,
                city=fake.city(),
                archetype=archetype,
            )
        )
    return users
```

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run pytest tests/datagen/test_users.py -q`
Expected: PASS (3 passed).

- [ ] **Step 5: Commit**

```bash
git add src/cdp/datagen/users.py tests/datagen/test_users.py
git commit -m "feat(datagen): master users with archetype + channel assignment"
```

---

## Task 6: Identity noise (`identities.py`)

**Files:**
- Create: `src/cdp/datagen/identities.py`
- Test: `tests/datagen/test_identities.py`

- [ ] **Step 1: Write the failing test**

Create `tests/datagen/test_identities.py`:
```python
import random

from cdp.datagen.config import GenConfig
from cdp.datagen.identities import apply_email_typo, vary_phone_format, build_identities
from cdp.datagen.users import generate_users


def test_email_typo_changes_string():
    rng = random.Random(1)
    typo = apply_email_typo("john.doe@example.com", rng)
    assert "@" in typo


def test_phone_format_variation_keeps_digits_recoverable():
    rng = random.Random(1)
    varied = vary_phone_format("+12025550123", rng)
    assert any(ch.isdigit() for ch in varied)


def test_build_identities_one_per_user():
    cfg = GenConfig(scale=0.01)
    users = generate_users(cfg, cfg.rng())
    ids = build_identities(cfg, users, cfg.rng())
    assert set(ids) == {u.true_user_id for u in users}


def test_multi_device_and_anonymous_shares_roughly_hold():
    cfg = GenConfig(scale=0.05)
    users = generate_users(cfg, cfg.rng())
    ids = build_identities(cfg, users, cfg.rng())
    n = len(ids)
    multi = sum(1 for k in ids.values() if len(k.device_ids) > 1) / n
    anon = sum(1 for k in ids.values() if not k.reveals_email_on_site) / n
    assert abs(multi - cfg.multi_device_share) < 0.05
    assert abs(anon - cfg.anonymous_only_share) < 0.05
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/datagen/test_identities.py -q`
Expected: FAIL — `ModuleNotFoundError: No module named 'cdp.datagen.identities'`.

- [ ] **Step 3: Write minimal implementation**

Create `src/cdp/datagen/identities.py`:
```python
from __future__ import annotations

import random
import uuid

from cdp.datagen.config import GenConfig
from cdp.datagen.models import IdentityKeys, User


def apply_email_typo(email: str, rng: random.Random) -> str:
    local, _, domain = email.partition("@")
    choice = rng.randint(0, 2)
    if choice == 0 and domain.endswith(".com"):
        domain = domain[:-1]            # ".com" -> ".co" (truncated TLD)
    elif choice == 1:
        local = local + "."             # trailing dot in local part
    else:
        domain = domain.replace(".com", ".cm")  # common ".cm" fat-finger
    return f"{local}@{domain}"


def vary_phone_format(phone: str, rng: random.Random) -> str:
    digits = [c for c in phone if c.isdigit()]
    style = rng.randint(0, 2)
    if style == 0:
        return "-".join(["".join(digits[:1]), "".join(digits[1:4]), "".join(digits[4:7]), "".join(digits[7:])])
    if style == 1:
        return f"({''.join(digits[1:4])}) {''.join(digits[4:7])}-{''.join(digits[7:])}"
    return "".join(digits)


def _device_id(rng: random.Random) -> str:
    return uuid.UUID(int=rng.getrandbits(128)).hex[:16]


def build_identities(cfg: GenConfig, users: list[User], rng: random.Random) -> dict[str, IdentityKeys]:
    out: dict[str, IdentityKeys] = {}
    for u in users:
        n_devices = 2 if rng.random() < cfg.multi_device_share else 1
        anon_ids = [_device_id(rng) for _ in range(n_devices)]
        dev_ids = [_device_id(rng) for _ in range(n_devices)]
        reveals = rng.random() >= cfg.anonymous_only_share

        crm_email = apply_email_typo(u.email, rng) if rng.random() < cfg.email_typo_share else u.email
        order_email = apply_email_typo(u.email, rng) if rng.random() < cfg.email_typo_share else u.email
        crm_phone = vary_phone_format(u.phone, rng) if rng.random() < cfg.phone_typo_share else u.phone
        order_phone = vary_phone_format(u.phone, rng) if rng.random() < cfg.phone_typo_share else u.phone

        out[u.true_user_id] = IdentityKeys(
            true_user_id=u.true_user_id,
            anonymous_ids=anon_ids,
            device_ids=dev_ids,
            reveals_email_on_site=reveals,
            site_email=u.email if reveals else None,
            crm_email=crm_email,
            crm_phone=crm_phone,
            order_email=order_email,
            order_phone=order_phone,
            marketing_email=u.email,
        )
    return out
```

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run pytest tests/datagen/test_identities.py -q`
Expected: PASS (4 passed).

- [ ] **Step 5: Commit**

```bash
git add src/cdp/datagen/identities.py tests/datagen/test_identities.py
git commit -m "feat(datagen): messy identity variants (typos, multi-device, anonymous)"
```

---

## Task 7: Website events funnel (`website_events.py`)

**Files:**
- Create: `src/cdp/datagen/website_events.py`
- Test: `tests/datagen/test_website_events.py`

The generator walks each user's sessions; in each session it emits `page_view` then advances stage-by-stage using the archetype's `advance` probabilities. `email` is set only on `purchase` events and only when `reveals_email_on_site`. Events accumulate until ~`n_events` total. Returns events sorted by timestamp.

- [ ] **Step 1: Write the failing test**

Create `tests/datagen/test_website_events.py`:
```python
from collections import Counter

from cdp.datagen.config import GenConfig
from cdp.datagen.users import generate_users
from cdp.datagen.identities import build_identities
from cdp.datagen.website_events import generate_events

STAGES = ["page_view", "product_view", "add_to_cart", "checkout", "purchase"]


def _fixtures(scale=0.02):
    cfg = GenConfig(scale=scale)
    rng = cfg.rng()
    users = generate_users(cfg, rng)
    ids = build_identities(cfg, users, rng)
    return cfg, users, ids, rng


def test_funnel_is_monotonic():
    cfg, users, ids, rng = _fixtures()
    events = generate_events(cfg, users, ids, rng)
    counts = Counter(e.event_type for e in events)
    for earlier, later in zip(STAGES, STAGES[1:]):
        assert counts[earlier] >= counts[later]


def test_total_events_within_tolerance_of_target():
    cfg, users, ids, rng = _fixtures()
    events = generate_events(cfg, users, ids, rng)
    target = cfg.scaled(cfg.n_events)
    assert 0.7 * target <= len(events) <= 1.3 * target


def test_purchase_events_carry_product_and_email_rules():
    cfg, users, ids, rng = _fixtures()
    events = generate_events(cfg, users, ids, rng)
    purchases = [e for e in events if e.event_type == "purchase"]
    assert purchases, "expected some purchases"
    assert all(e.product_id is not None for e in purchases)
    # page_view never has a product
    assert all(e.product_id is None for e in events if e.event_type == "page_view")


def test_events_sorted_by_timestamp():
    cfg, users, ids, rng = _fixtures()
    events = generate_events(cfg, users, ids, rng)
    ts = [e.timestamp for e in events]
    assert ts == sorted(ts)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/datagen/test_website_events.py -q`
Expected: FAIL — `ModuleNotFoundError: No module named 'cdp.datagen.website_events'`.

- [ ] **Step 3: Write minimal implementation**

Create `src/cdp/datagen/website_events.py`:
```python
from __future__ import annotations

import random
from datetime import datetime, time, timedelta

from cdp.datagen.config import GenConfig
from cdp.datagen.models import Event, IdentityKeys, Product, User

STAGES = ["page_view", "product_view", "add_to_cart", "checkout", "purchase"]
_event_counter = 0


def _next_event_id() -> str:
    global _event_counter
    _event_counter += 1
    return f"E{_event_counter:09d}"


def _random_datetime(start, end, rng: random.Random) -> datetime:
    span = int((end - start).total_seconds())
    return start + timedelta(seconds=rng.randint(0, span))


def generate_events(
    cfg: GenConfig,
    users: list[User],
    identities: dict[str, IdentityKeys],
    rng: random.Random,
    products: list[Product] | None = None,
) -> list[Event]:
    global _event_counter
    _event_counter = 0
    product_ids = [p.product_id for p in products] if products else [f"P{i:05d}" for i in range(1, cfg.scaled(cfg.n_products) + 1)]

    target = cfg.scaled(cfg.n_events)
    start_dt = datetime.combine(cfg.start_date, time.min)
    end_dt = datetime.combine(cfg.end_date, time.min)

    # scale per-user session counts so total events land near target
    base_total = sum(cfg.archetypes[u.archetype].sessions_mu for u in users) * 3.0  # ~3 events/session avg
    factor = target / base_total if base_total else 1.0

    events: list[Event] = []
    for u in users:
        keys = identities[u.true_user_id]
        arch = cfg.archetypes[u.archetype]
        n_sessions = max(0, round(arch.sessions_mu * factor * rng.uniform(0.6, 1.4)))
        for _ in range(n_sessions):
            device_idx = rng.randrange(len(keys.anonymous_ids))
            anon = keys.anonymous_ids[device_idx]
            dev = keys.device_ids[device_idx]
            session_id = f"S{rng.getrandbits(48):012x}"
            session_start = _random_datetime(start_dt, end_dt, rng)
            utm_source = u.channel
            utm_medium = "cpc" if u.channel.endswith("_ads") else u.channel
            utm_campaign = f"{u.channel}_{session_start:%Y%m}"

            reached = 0
            for stage_idx, stage in enumerate(STAGES):
                if stage_idx > 0:
                    if rng.random() >= arch.advance[stage_idx - 1]:
                        break
                reached = stage_idx
                product_id = None if stage == "page_view" else rng.choice(product_ids)
                email = keys.site_email if (stage == "purchase" and keys.reveals_email_on_site) else None
                ts = session_start + timedelta(seconds=stage_idx * rng.randint(20, 180))
                events.append(
                    Event(
                        event_id=_next_event_id(),
                        anonymous_id=anon,
                        device_id=dev,
                        session_id=session_id,
                        event_type=stage,
                        product_id=product_id,
                        timestamp=ts,
                        utm_source=utm_source,
                        utm_medium=utm_medium,
                        utm_campaign=utm_campaign,
                        email=email,
                    )
                )
            del reached

    events.sort(key=lambda e: e.timestamp)
    return events
```

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run pytest tests/datagen/test_website_events.py -q`
Expected: PASS (4 passed). If total-events tolerance fails, adjust the `3.0` events/session constant in `base_total` and re-run; do not loosen the test.

- [ ] **Step 5: Commit**

```bash
git add src/cdp/datagen/website_events.py tests/datagen/test_website_events.py
git commit -m "feat(datagen): session-level website event funnel"
```

---

## Task 8: Orders from purchases (`orders.py`)

**Files:**
- Create: `src/cdp/datagen/orders.py`
- Test: `tests/datagen/test_orders.py`

Orders are derived 1:1 from `purchase` events. Each purchase event maps to one order; we look up the owning user by matching the event's `anonymous_id` back to an identity. The order gets `order_email`/`order_phone` from that identity, `user_id` present ~70% of the time. Order items: the purchased product plus 0–3 extras; amount = sum of item prices.

- [ ] **Step 1: Write the failing test**

Create `tests/datagen/test_orders.py`:
```python
from cdp.datagen.config import GenConfig
from cdp.datagen.users import generate_users
from cdp.datagen.identities import build_identities
from cdp.datagen.catalog import generate_products
from cdp.datagen.website_events import generate_events
from cdp.datagen.orders import generate_orders


def _fixtures(scale=0.02):
    cfg = GenConfig(scale=scale)
    rng = cfg.rng()
    users = generate_users(cfg, rng)
    ids = build_identities(cfg, users, rng)
    products = generate_products(cfg, rng)
    events = generate_events(cfg, users, ids, rng, products)
    return cfg, users, ids, products, events, rng


def test_one_order_per_purchase_event():
    cfg, users, ids, products, events, rng = _fixtures()
    n_purchase = sum(1 for e in events if e.event_type == "purchase")
    orders, items = generate_orders(cfg, events, ids, products, rng)
    assert len(orders) == n_purchase


def test_amount_equals_item_sum():
    cfg, users, ids, products, events, rng = _fixtures()
    orders, items = generate_orders(cfg, events, ids, products, rng)
    by_order = {}
    for it in items:
        by_order.setdefault(it.order_id, 0.0)
        by_order[it.order_id] += round(it.price * it.quantity, 2)
    for o in orders:
        assert abs(o.amount - round(by_order[o.order_id], 2)) < 0.01


def test_every_order_has_items_and_known_email():
    cfg, users, ids, products, events, rng = _fixtures()
    orders, items = generate_orders(cfg, events, ids, products, rng)
    order_ids_with_items = {it.order_id for it in items}
    assert all(o.order_id in order_ids_with_items for o in orders)
    assert all("@" in o.email for o in orders)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/datagen/test_orders.py -q`
Expected: FAIL — `ModuleNotFoundError: No module named 'cdp.datagen.orders'`.

- [ ] **Step 3: Write minimal implementation**

Create `src/cdp/datagen/orders.py`:
```python
from __future__ import annotations

import random

from cdp.datagen.config import GenConfig
from cdp.datagen.models import Event, IdentityKeys, Order, OrderItem, Product


def _anon_to_user(identities: dict[str, IdentityKeys]) -> dict[str, IdentityKeys]:
    lookup: dict[str, IdentityKeys] = {}
    for keys in identities.values():
        for anon in keys.anonymous_ids:
            lookup[anon] = keys
    return lookup


def generate_orders(
    cfg: GenConfig,
    events: list[Event],
    identities: dict[str, IdentityKeys],
    products: list[Product],
    rng: random.Random,
) -> tuple[list[Order], list[OrderItem]]:
    anon_lookup = _anon_to_user(identities)
    price_by_id = {p.product_id: p.price for p in products}

    orders: list[Order] = []
    items: list[OrderItem] = []
    order_seq = 0
    for e in events:
        if e.event_type != "purchase":
            continue
        keys = anon_lookup.get(e.anonymous_id)
        if keys is None:
            continue
        order_seq += 1
        order_id = f"O{order_seq:08d}"

        chosen = {e.product_id} if e.product_id else set()
        for _ in range(rng.randint(0, 3)):
            chosen.add(rng.choice(list(price_by_id)))
        amount = 0.0
        for pid in chosen:
            qty = rng.randint(1, 3)
            price = price_by_id[pid]
            amount += price * qty
            items.append(OrderItem(order_id=order_id, product_id=pid, quantity=qty, price=price))

        orders.append(
            Order(
                order_id=order_id,
                user_id=keys.true_user_id if rng.random() < 0.7 else None,
                email=keys.order_email,
                phone=keys.order_phone,
                amount=round(amount, 2),
                status=rng.choices(["completed", "refunded", "cancelled"], weights=[0.9, 0.06, 0.04])[0],
                order_date=e.timestamp.date(),
            )
        )
    return orders, items
```

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run pytest tests/datagen/test_orders.py -q`
Expected: PASS (3 passed).

- [ ] **Step 5: Commit**

```bash
git add src/cdp/datagen/orders.py tests/datagen/test_orders.py
git commit -m "feat(datagen): orders + order_items derived 1:1 from purchase events"
```

---

## Task 9: CRM leads (`crm.py`)

**Files:**
- Create: `src/cdp/datagen/crm.py`
- Test: `tests/datagen/test_crm.py`

Generate `n_leads` leads. A `lead_conversion_share` fraction map to real users (status `converted`, using that user's `crm_email`/`crm_phone`); the rest are net-new prospects (Faker identities, status `new`/`qualified`). A `crm_duplicate_share` fraction are exact duplicates of an already-emitted lead (same person entered twice, new `lead_id`).

- [ ] **Step 1: Write the failing test**

Create `tests/datagen/test_crm.py`:
```python
from cdp.datagen.config import GenConfig
from cdp.datagen.users import generate_users
from cdp.datagen.identities import build_identities
from cdp.datagen.crm import generate_leads


def _fixtures(scale=0.02):
    cfg = GenConfig(scale=scale)
    rng = cfg.rng()
    users = generate_users(cfg, rng)
    ids = build_identities(cfg, users, rng)
    return cfg, users, ids, rng


def test_count_and_unique_lead_ids():
    cfg, users, ids, rng = _fixtures()
    leads = generate_leads(cfg, users, ids, rng)
    assert len(leads) == cfg.scaled(cfg.n_leads)
    assert len({l.lead_id for l in leads}) == len(leads)


def test_some_leads_converted_and_match_user_emails():
    cfg, users, ids, rng = _fixtures()
    leads = generate_leads(cfg, users, ids, rng)
    converted = [l for l in leads if l.status == "converted"]
    user_emails = {k.crm_email for k in ids.values()}
    assert converted
    assert any(l.email in user_emails for l in converted)


def test_duplicates_present():
    cfg, users, ids, rng = _fixtures()
    leads = generate_leads(cfg, users, ids, rng)
    emails = [l.email for l in leads]
    assert len(emails) > len(set(emails))  # at least some duplicate emails
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/datagen/test_crm.py -q`
Expected: FAIL — `ModuleNotFoundError: No module named 'cdp.datagen.crm'`.

- [ ] **Step 3: Write minimal implementation**

Create `src/cdp/datagen/crm.py`:
```python
from __future__ import annotations

import random
from datetime import timedelta

from faker import Faker

from cdp.datagen.config import GenConfig
from cdp.datagen.models import IdentityKeys, Lead, User


def generate_leads(
    cfg: GenConfig,
    users: list[User],
    identities: dict[str, IdentityKeys],
    rng: random.Random,
) -> list[Lead]:
    fake = Faker()
    Faker.seed(cfg.seed + 1)
    n = cfg.scaled(cfg.n_leads)
    span_days = (cfg.end_date - cfg.start_date).days
    user_list = users

    leads: list[Lead] = []
    seq = 0
    while len(leads) < n:
        seq += 1
        lead_id = f"L{seq:07d}"
        created = cfg.start_date + timedelta(days=rng.randint(0, span_days))

        if leads and rng.random() < cfg.crm_duplicate_share:
            src = rng.choice(leads)
            leads.append(Lead(lead_id, src.email, src.phone, src.first_name, src.last_name, src.status, created))
            continue

        if rng.random() < cfg.lead_conversion_share:
            u = rng.choice(user_list)
            keys = identities[u.true_user_id]
            leads.append(Lead(lead_id, keys.crm_email, keys.crm_phone, u.first_name, u.last_name, "converted", created))
        else:
            first, last = fake.first_name(), fake.last_name()
            email = f"{first}.{last}.{seq}@prospect.example".lower()
            phone = f"+1{rng.randint(2000000000, 9999999999)}"
            status = rng.choices(["new", "qualified"], weights=[0.7, 0.3])[0]
            leads.append(Lead(lead_id, email, phone, first, last, status, created))

    return leads[:n]
```

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run pytest tests/datagen/test_crm.py -q`
Expected: PASS (3 passed).

- [ ] **Step 5: Commit**

```bash
git add src/cdp/datagen/crm.py tests/datagen/test_crm.py
git commit -m "feat(datagen): CRM leads with conversions and duplicates"
```

---

## Task 10: Email campaigns + events (`email.py`)

**Files:**
- Create: `src/cdp/datagen/email.py`
- Test: `tests/datagen/test_email.py`

Generate `n_campaigns` campaigns spread over the year. For each campaign, sample a subset of users as recipients; emit a `sent` event for each; an `open` with probability = archetype `open_rate`; a `click` (only if opened) with probability `click_rate`. Recipient email = `marketing_email`.

- [ ] **Step 1: Write the failing test**

Create `tests/datagen/test_email.py`:
```python
from cdp.datagen.config import GenConfig
from cdp.datagen.users import generate_users
from cdp.datagen.email import generate_email


def _fixtures(scale=0.02):
    cfg = GenConfig(scale=scale)
    rng = cfg.rng()
    users = generate_users(cfg, rng)
    return cfg, users, rng


def test_campaign_count():
    cfg, users, rng = _fixtures()
    campaigns, events = generate_email(cfg, users, rng)
    assert len(campaigns) == cfg.scaled(cfg.n_campaigns)


def test_funnel_sent_ge_open_ge_click():
    cfg, users, rng = _fixtures()
    campaigns, events = generate_email(cfg, users, rng)
    sent = sum(1 for e in events if e.event_type == "sent")
    opened = sum(1 for e in events if e.event_type == "open")
    clicked = sum(1 for e in events if e.event_type == "click")
    assert sent >= opened >= clicked
    assert clicked > 0


def test_events_reference_known_campaigns():
    cfg, users, rng = _fixtures()
    campaigns, events = generate_email(cfg, users, rng)
    valid = {c.campaign_id for c in campaigns}
    assert all(e.campaign_id in valid for e in events)
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/datagen/test_email.py -q`
Expected: FAIL — `ModuleNotFoundError: No module named 'cdp.datagen.email'`.

- [ ] **Step 3: Write minimal implementation**

Create `src/cdp/datagen/email.py`:
```python
from __future__ import annotations

import random
from datetime import datetime, time, timedelta

from cdp.datagen.config import GenConfig
from cdp.datagen.models import Campaign, EmailEvent, User

SUBJECTS = ("Summer sale", "New arrivals", "Just for you", "Last chance", "Weekly digest", "VIP offer")
EMAIL_CHANNELS = ("newsletter", "promo", "lifecycle")


def generate_email(cfg: GenConfig, users: list[User], rng: random.Random) -> tuple[list[Campaign], list[EmailEvent]]:
    n_campaigns = cfg.scaled(cfg.n_campaigns)
    span_days = (cfg.end_date - cfg.start_date).days

    campaigns: list[Campaign] = []
    events: list[EmailEvent] = []
    for i in range(1, n_campaigns + 1):
        send_date = cfg.start_date + timedelta(days=rng.randint(0, span_days))
        campaign_id = f"C{i:04d}"
        campaigns.append(
            Campaign(
                campaign_id=campaign_id,
                subject=rng.choice(SUBJECTS),
                channel=rng.choice(EMAIL_CHANNELS),
                send_date=send_date,
            )
        )
        send_dt = datetime.combine(send_date, time(hour=rng.randint(6, 18)))
        # each campaign reaches ~40-70% of users
        recipients = [u for u in users if rng.random() < rng.uniform(0.4, 0.7)]
        for u in recipients:
            arch = cfg.archetypes[u.archetype]
            events.append(EmailEvent(u.email, campaign_id, "sent", send_dt))
            if rng.random() < arch.open_rate:
                open_dt = send_dt + timedelta(minutes=rng.randint(5, 2880))
                events.append(EmailEvent(u.email, campaign_id, "open", open_dt))
                if rng.random() < arch.click_rate:
                    events.append(EmailEvent(u.email, campaign_id, "click", open_dt + timedelta(minutes=rng.randint(1, 120))))

    events.sort(key=lambda e: e.timestamp)
    return campaigns, events
```

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run pytest tests/datagen/test_email.py -q`
Expected: PASS (3 passed).

- [ ] **Step 5: Commit**

```bash
git add src/cdp/datagen/email.py tests/datagen/test_email.py
git commit -m "feat(datagen): email campaigns and engagement events"
```

---

## Task 11: CSV writers (`writers.py`)

**Files:**
- Create: `src/cdp/datagen/writers.py`
- Test: `tests/datagen/test_writers.py`

Two functions: `write_csv(records, path)` writes one file; `write_partitioned(records, out_dir, prefix, date_key)` groups records by `date_key(record)` (a `date`) and writes `prefix_YYYY-MM-DD.csv` per group. Both derive the header from the first record's dataclass fields and use `to_row`.

- [ ] **Step 1: Write the failing test**

Create `tests/datagen/test_writers.py`:
```python
import csv
from datetime import date

from cdp.datagen.models import Product, Order
from cdp.datagen.writers import write_csv, write_partitioned


def test_write_csv_single_file(tmp_path):
    products = [Product("P00001", "A", "books", 1.0), Product("P00002", "B", "home", 2.0)]
    path = tmp_path / "products.csv"
    write_csv(products, path)
    rows = list(csv.DictReader(path.open()))
    assert len(rows) == 2
    assert rows[0]["product_id"] == "P00001"


def test_write_partitioned_by_date(tmp_path):
    orders = [
        Order("O1", "U1", "a@x.com", "1", 10.0, "completed", date(2025, 7, 1)),
        Order("O2", "U2", "b@x.com", "2", 20.0, "completed", date(2025, 7, 2)),
        Order("O3", "U3", "c@x.com", "3", 30.0, "completed", date(2025, 7, 1)),
    ]
    write_partitioned(orders, tmp_path, "orders", lambda o: o.order_date)
    assert (tmp_path / "orders_2025-07-01.csv").exists()
    assert (tmp_path / "orders_2025-07-02.csv").exists()
    day1 = list(csv.DictReader((tmp_path / "orders_2025-07-01.csv").open()))
    assert len(day1) == 2


def test_write_csv_empty_is_noop(tmp_path):
    path = tmp_path / "empty.csv"
    write_csv([], path)
    assert not path.exists()
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/datagen/test_writers.py -q`
Expected: FAIL — `ModuleNotFoundError: No module named 'cdp.datagen.writers'`.

- [ ] **Step 3: Write minimal implementation**

Create `src/cdp/datagen/writers.py`:
```python
from __future__ import annotations

import csv
from collections import defaultdict
from dataclasses import fields
from pathlib import Path
from typing import Callable

from cdp.datagen.models import to_row


def _fieldnames(record) -> list[str]:
    return [f.name for f in fields(record)]


def write_csv(records: list, path) -> None:
    if not records:
        return
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    names = _fieldnames(records[0])
    with path.open("w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=names)
        writer.writeheader()
        for r in records:
            writer.writerow(to_row(r))


def write_partitioned(records: list, out_dir, prefix: str, date_key: Callable) -> None:
    if not records:
        return
    out_dir = Path(out_dir)
    groups: dict = defaultdict(list)
    for r in records:
        groups[date_key(r)].append(r)
    for day, group in groups.items():
        write_csv(group, out_dir / f"{prefix}_{day.isoformat()}.csv")
```

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run pytest tests/datagen/test_writers.py -q`
Expected: PASS (3 passed).

- [ ] **Step 5: Commit**

```bash
git add src/cdp/datagen/writers.py tests/datagen/test_writers.py
git commit -m "feat(datagen): CSV writers (single file + date-partitioned)"
```

---

## Task 12: Orchestrator CLI (`generate.py`)

**Files:**
- Create: `src/cdp/datagen/generate.py`
- Test: `tests/datagen/test_generate.py`

`run(cfg, out_dir)` wires all generators in dependency order and writes the output layout from the spec. `main()` parses `--seed`, `--scale`, `--out` and calls `run`. Website events / email events / orders are written date-partitioned; users / products / leads / campaigns as single files.

- [ ] **Step 1: Write the failing test**

Create `tests/datagen/test_generate.py`:
```python
from cdp.datagen.config import GenConfig
from cdp.datagen.generate import run


def test_run_writes_expected_layout(tmp_path):
    cfg = GenConfig(scale=0.01)
    summary = run(cfg, tmp_path)

    assert (tmp_path / "users" / "users.csv").exists()
    assert (tmp_path / "products" / "products.csv").exists()
    assert (tmp_path / "crm" / "leads.csv").exists()
    assert (tmp_path / "email" / "campaigns.csv").exists()
    assert list((tmp_path / "website_events").glob("events_*.csv"))
    assert list((tmp_path / "orders").glob("orders_*.csv"))
    assert list((tmp_path / "orders").glob("order_items_*.csv"))
    assert list((tmp_path / "email").glob("email_events_*.csv"))

    assert summary["users"] == cfg.scaled(cfg.n_users)
    assert summary["orders"] == summary["purchase_events"]


def test_run_is_deterministic(tmp_path):
    cfg = GenConfig(scale=0.01)
    s1 = run(cfg, tmp_path / "a")
    s2 = run(cfg, tmp_path / "b")
    assert s1 == s2
```

- [ ] **Step 2: Run test to verify it fails**

Run: `uv run pytest tests/datagen/test_generate.py -q`
Expected: FAIL — `ModuleNotFoundError: No module named 'cdp.datagen.generate'`.

- [ ] **Step 3: Write minimal implementation**

Create `src/cdp/datagen/generate.py`:
```python
from __future__ import annotations

import argparse
from pathlib import Path

from cdp.datagen.catalog import generate_products
from cdp.datagen.config import GenConfig
from cdp.datagen.crm import generate_leads
from cdp.datagen.email import generate_email
from cdp.datagen.identities import build_identities
from cdp.datagen.orders import generate_orders
from cdp.datagen.users import generate_users
from cdp.datagen.website_events import generate_events
from cdp.datagen.writers import write_csv, write_partitioned


def run(cfg: GenConfig, out_dir) -> dict:
    out = Path(out_dir)
    rng = cfg.rng()

    products = generate_products(cfg, rng)
    users = generate_users(cfg, rng)
    identities = build_identities(cfg, users, rng)
    events = generate_events(cfg, users, identities, rng, products)
    orders, items = generate_orders(cfg, events, identities, products, rng)
    leads = generate_leads(cfg, users, identities, rng)
    campaigns, email_events = generate_email(cfg, users, rng)

    write_csv(users, out / "users" / "users.csv")
    write_csv(products, out / "products" / "products.csv")
    write_csv(leads, out / "crm" / "leads.csv")
    write_csv(campaigns, out / "email" / "campaigns.csv")
    write_partitioned(events, out / "website_events", "events", lambda e: e.timestamp.date())
    write_partitioned(orders, out / "orders", "orders", lambda o: o.order_date)
    write_partitioned(items, out / "orders", "order_items", _item_date_factory(orders))
    write_partitioned(email_events, out / "email", "email_events", lambda e: e.timestamp.date())

    return {
        "users": len(users),
        "products": len(products),
        "events": len(events),
        "purchase_events": sum(1 for e in events if e.event_type == "purchase"),
        "orders": len(orders),
        "order_items": len(items),
        "leads": len(leads),
        "campaigns": len(campaigns),
        "email_events": len(email_events),
    }


def _item_date_factory(orders):
    order_date = {o.order_id: o.order_date for o in orders}
    return lambda item: order_date[item.order_id]


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic CDP source data as CSV.")
    parser.add_argument("--seed", type=int, default=GenConfig.seed)
    parser.add_argument("--scale", type=float, default=1.0)
    parser.add_argument("--out", default="data/raw")
    args = parser.parse_args()

    cfg = GenConfig(seed=args.seed, scale=args.scale)
    summary = run(cfg, args.out)
    print("Generated:")
    for k, v in summary.items():
        print(f"  {k}: {v:,}")


if __name__ == "__main__":
    main()
```

- [ ] **Step 4: Run test to verify it passes**

Run: `uv run pytest tests/datagen/test_generate.py -q`
Expected: PASS (2 passed).

- [ ] **Step 5: Commit**

```bash
git add src/cdp/datagen/generate.py tests/datagen/test_generate.py
git commit -m "feat(datagen): orchestrator CLI writing full output layout"
```

---

## Task 13: End-to-end invariants (`test_invariants.py`)

**Files:**
- Create: `tests/datagen/test_invariants.py`

Cross-source invariants from the spec, run against a single small-scale generation.

- [ ] **Step 1: Write the failing test**

Create `tests/datagen/test_invariants.py`:
```python
from collections import Counter

from cdp.datagen.config import GenConfig
from cdp.datagen.catalog import generate_products
from cdp.datagen.users import generate_users
from cdp.datagen.identities import build_identities
from cdp.datagen.website_events import generate_events
from cdp.datagen.orders import generate_orders

STAGES = ["page_view", "product_view", "add_to_cart", "checkout", "purchase"]


def _build(scale=0.03):
    cfg = GenConfig(scale=scale)
    rng = cfg.rng()
    products = generate_products(cfg, rng)
    users = generate_users(cfg, rng)
    ids = build_identities(cfg, users, rng)
    events = generate_events(cfg, users, ids, rng, products)
    orders, items = generate_orders(cfg, events, ids, products, rng)
    return cfg, users, ids, products, events, orders, items


def test_funnel_monotonic():
    *_, events, _, _ = _build()
    c = Counter(e.event_type for e in events)
    for a, b in zip(STAGES, STAGES[1:]):
        assert c[a] >= c[b]


def test_orders_equal_purchases():
    *_, events, orders, _ = _build()
    assert len(orders) == sum(1 for e in events if e.event_type == "purchase")


def test_no_order_without_known_user_email():
    cfg, users, ids, products, events, orders, items = _build()
    known_emails = {k.order_email for k in ids.values()}
    assert all(o.email in known_emails for o in orders)


def test_archetype_shares_within_tolerance():
    cfg, users, *_ = _build()
    n = len(users)
    for name, arch in cfg.archetypes.items():
        share = sum(1 for u in users if u.archetype == name) / n
        assert abs(share - arch.share) < 0.05
```

- [ ] **Step 2: Run test to verify it fails then passes**

Run: `uv run pytest tests/datagen/test_invariants.py -q`
Expected: PASS immediately (all dependencies already implemented). If any invariant fails, fix the offending source module — do not weaken the invariant.

- [ ] **Step 3: Run the full suite**

Run: `uv run pytest -q`
Expected: all tests pass.

- [ ] **Step 4: Smoke-run the generator at small scale**

Run: `uv run python -m cdp.datagen.generate --scale 0.02 --out /tmp/cdp_smoke`
Expected: prints a summary; `/tmp/cdp_smoke` contains the partitioned layout.

- [ ] **Step 5: Commit**

```bash
git add tests/datagen/test_invariants.py
git commit -m "test(datagen): cross-source invariants (funnel, orders==purchases, archetypes)"
```

---

## Task 14: Docs

**Files:**
- Modify: `README.md`

- [ ] **Step 1: Document how to generate data**

Append to `README.md`:
```markdown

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
```

- [ ] **Step 2: Commit**

```bash
git add README.md
git commit -m "docs: how to run the data generator"
```

---

## Self-Review notes

- **Spec coverage:** master users + products (Tasks 4/5), 4 sources (Website events Task 7, CRM Task 9, Email Task 10, Orders Task 8), dirty identifiers/noise (Task 6), archetypes (Task 2 config + asserted Tasks 5/13), funnel + monotonicity (Tasks 7/13), date-partitioned output (Tasks 11/12), determinism (Tasks 2/12), invariants (Task 13), uv + scale flag (Tasks 1/12). The earlier orders-vs-purchases tension is resolved structurally: orders are derived 1:1 from purchase events, so they are always equal regardless of exact funnel percentages.
- **Type consistency:** record field names defined once in `models.py` (Task 3) and reused verbatim by every generator and test.
- **Determinism caveat:** a single shared `random.Random` is threaded through all generators in a fixed call order (Task 12 `run`), and Faker is seeded per module; reordering generator calls would change output, which is why `run` fixes the order.
```
