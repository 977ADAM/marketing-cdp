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
