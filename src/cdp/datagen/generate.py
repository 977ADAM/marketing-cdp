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
