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
