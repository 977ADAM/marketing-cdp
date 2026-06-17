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

        chosen: list[str] = []
        if e.product_id:
            chosen.append(e.product_id)
        for _ in range(rng.randint(0, 3)):
            pid = rng.choice(list(price_by_id))
            if pid not in chosen:
                chosen.append(pid)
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
