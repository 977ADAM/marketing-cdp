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
CLICKHOUSE_JDBC_JAR = JARS_DIR / "clickhouse-jdbc-0.6.5-shaded.jar"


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
