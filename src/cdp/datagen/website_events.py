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
