# Data Generator — Design Spec (CDP MVP v1, sub-project #1)

**Date:** 2026-06-17
**Status:** Approved (design), pending implementation plan
**Sub-project:** #1 of 5 in the CDP MVP v1 roadmap

## Context

We are building a Customer Data Platform (CDP) for a marketing business. Target
end-to-end pipeline:

```
4 sources (Website Events, CRM, Email Marketing, Orders)
  -> Airflow (orchestration)
  -> PySpark (transforms)
  -> ClickHouse (storage)
  -> Customer 360 (unified profile / identity resolution)
  -> Segments
  -> Marketing Analytics
```

The full system is decomposed into 5 sub-projects, each with its own
spec -> plan -> implementation cycle:

1. **Data Generator** (this spec) — synthetic sources -> CSV
2. Ingestion — Airflow + PySpark: CSV -> ClickHouse (raw/staging)
3. Customer 360 — identity resolution, unified profile
4. Segments — segmentation
5. Marketing Analytics — marts and metrics

This spec covers **sub-project #1 only**. Everything downstream depends on the
data it produces.

## Goal

Generate a realistic, **connected**, **deterministic** synthetic dataset that
emulates real-world marketing data exports as CSV files. The data must be
"smart" enough that downstream identity resolution, segmentation, and analytics
produce meaningful results (not noise), and "messy" enough that identity
resolution is a real task rather than a trivial join.

- Time span: **June 2025 – June 2026** (12 months). Reference "today" = 2026-06-17.
- Determinism: fixed seed -> identical output (verifiable via md5).
- Tech: pure Python + Faker (PySpark is reserved for the ingestion sub-project).

## Section 1 — Data Model (entities & relationships)

### Master entities (ground truth)
Not delivered as an ingestion "source"; used to verify identity resolution.

- **users** (100k): `true_user_id`, full name, true email, true phone,
  registration date, acquisition channel
  (`google_ads`/`facebook_ads`/`organic`/`email`/`linkedin`), city,
  behavioral archetype (see Section 3).
- **products** (~500): `product_id`, category, price. Used by `product_view`
  events and orders.

### 4 sources (the actual CSV exports -> ingestion)

1. **Website Events** — event types: `page_view`, `product_view`,
   `add_to_cart`, `checkout`, `purchase`. Fields: `anonymous_id`, `device_id`,
   `session_id`, `event_type`, `product_id?`, `timestamp`,
   `utm_source/medium/campaign`, `email?` (appears only after login/purchase).
   A share of traffic is purely anonymous (no email ever).
2. **CRM** — leads: `lead_id`, `email`, `phone`, name, `status`
   (new/qualified/converted), date. A share of leads convert to buyers.
3. **Email Marketing** — `campaigns` (id, subject, send date, channel) +
   `email_events` (`email`, `campaign_id`, `sent`/`open`/`click`, timestamp).
4. **Orders** — `orders` (`order_id`, `email`, `phone`, `user_id?`, amount,
   date, status) + `order_items` (`order_id`, `product_id`, qty, price). Tied to
   real `purchase` events.

### Linking logic (the "dirty identifiers")
One real person -> different keys across sources:
- Website: `anonymous_id` / `device_id`; email only after login/purchase
- CRM / Orders / Email: `email`, `phone`

Noise injected on top (see Section 2) so that Customer 360 must stitch
identities by email/phone/device rather than a shared key.

## Section 2 — Volumes, funnel & noise parameters

All values are deterministic from the seed and live as named constants in
`config.py`.

### Target volumes
- users: 100,000
- products: ~500
- website events: 1,000,000 (distributed across the funnel)
- orders: 100,000 (+ order_items, ~1–4 lines per order)
- CRM leads: ~30,000 (a share convert)
- email: ~50 campaigns, email_events ~300k–500k (sent/open/click)

### Event funnel (session-level, realistic drop-off)
Approximate shares of the 1M events, tuned so `purchase` events ≈ 100k and
match the `orders` target (each purchase produces exactly one order). Shares are
monotonic down the funnel:

```
page_view      ~45%
product_view   ~20%
add_to_cart    ~13%
checkout       ~12%
purchase       ~10%   -> ~100k purchases = ~100k orders
```

Note: a ~10% page-view-to-purchase rate is higher than a typical real-world
storefront; it is a deliberate consequence of keeping both approved headline
numbers (1M events, 100k orders) with a one-purchase-per-order rule. If we later
prefer realistic conversion (~3–4%), the lever is to either raise total events
to ~2.5M or lower the orders target to ~40k. Captured here as an explicit
decision rather than a silent assumption.

Funnel is enforced **within a session**: no `purchase` without a preceding
`add_to_cart`/`checkout` in the same or earlier sessions.

### Noise parameters (tunable named constants)
- ~15% of website traffic is purely anonymous (never has email)
- ~5% of emails contain typos (`gmail.cm`, extra dots)
- ~10% of phones in varied formats / with typos
- ~20% of users have 2 devices (`device_id`)
- ~3% duplicate leads in CRM (same person entered twice)

## Section 3 — Behavioral archetypes

Each user gets an archetype at creation that drives behavior, turning random
noise into data where segmentation finds real structure. Archetype affects:
session frequency, funnel depth, average order value, recency of last purchase,
email open/click rate, and acquisition-channel bias (e.g. `linkedin` skews to
higher-value B2B leads).

| Archetype | Share | Behavior |
|---|---|---|
| Champions | 8% | frequent purchases, high AOV, high email open/click, low recency |
| Loyal | 22% | regular purchases, mid AOV, good email engagement |
| Promising | 30% | 1–2 purchases, active on site, mid email engagement |
| At-risk | 25% | purchased long ago, declining activity, ignore email |
| Churned / Window-shoppers | 15% | many page/product views, almost no purchases |

These provide the "correct answers" for future RFM/segmentation, so we can
verify Customer 360 and Segments actually recover them.

## Section 4 — Technology, code structure & output

### Technology
Pure Python + Faker, fixed seed (deterministic). Dependencies managed with
**`uv`** (`uv add ...`, `uv run ...`) — `pyproject.toml` + `uv.lock` are the
source of truth. Deps: `faker`, optionally `numpy` (distributions) and `pandas`
(CSV writing; csv stdlib is an acceptable alternative).

### Code structure
```
src/cdp/datagen/
  config.py          # all constants: volumes, funnel/noise/archetype shares, seed, dates
  catalog.py         # products generation
  users.py           # master users + archetypes + true email/phone/channels
  identities.py      # spread into dirty keys (anon_id, device, typos)
  website_events.py  # session-level funnel -> events
  crm.py             # leads (+ duplicates, conversions)
  email.py           # campaigns + email_events
  orders.py          # orders + order_items (from purchase events)
  writers.py         # CSV writing with date partitions
  generate.py        # entry point: orchestrates all generators
```

### Output layout
```
data/raw/
  users/users.csv                          # ground truth
  products/products.csv
  website_events/events_YYYY-MM-DD.csv      # daily partitions
  crm/leads.csv
  email/campaigns.csv
  email/email_events_YYYY-MM-DD.csv
  orders/orders_YYYY-MM-DD.csv
  orders/order_items_YYYY-MM-DD.csv
```

### Run
`python -m cdp.datagen.generate` (or via `main.py`). Parameters (seed, scale)
from `config.py`, plus a `--scale 0.1` flag for a fast dev run (10k users)
without editing code.

### Generation order (due to relationships)
products -> users(+archetypes) -> identities -> website_events(funnel) ->
orders(from purchase) -> crm(leads, some convert to users) ->
email(campaigns + events over users).

### Testing — post-generation invariants (pytest)
- every `purchase` event has a matching order
- funnel counts are monotonic (page_view >= product_view >= ... >= purchase)
- archetype shares converge to configured targets (within tolerance)
- no `order` without a source user
- determinism: two runs with the same seed produce identical md5 per file

## Out of scope (deferred to later sub-projects)
- Loading into ClickHouse (sub-project #2)
- Identity resolution logic (sub-project #3)
- Segmentation rules (sub-project #4)
- Analytics marts/metrics (sub-project #5)
