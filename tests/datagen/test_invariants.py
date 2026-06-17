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
