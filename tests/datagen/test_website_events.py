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
