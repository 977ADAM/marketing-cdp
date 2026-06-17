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
