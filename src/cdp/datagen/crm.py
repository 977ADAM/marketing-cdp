from __future__ import annotations

import random
from datetime import timedelta

from faker import Faker

from cdp.datagen.config import GenConfig
from cdp.datagen.models import IdentityKeys, Lead, User


def generate_leads(
    cfg: GenConfig,
    users: list[User],
    identities: dict[str, IdentityKeys],
    rng: random.Random,
) -> list[Lead]:
    fake = Faker()
    Faker.seed(cfg.seed + 1)
    n = cfg.scaled(cfg.n_leads)
    span_days = (cfg.end_date - cfg.start_date).days
    user_list = users

    leads: list[Lead] = []
    seq = 0
    while len(leads) < n:
        seq += 1
        lead_id = f"L{seq:07d}"
        created = cfg.start_date + timedelta(days=rng.randint(0, span_days))

        if leads and rng.random() < cfg.crm_duplicate_share:
            src = rng.choice(leads)
            leads.append(Lead(lead_id, src.email, src.phone, src.first_name, src.last_name, src.status, created))
            continue

        if rng.random() < cfg.lead_conversion_share:
            u = rng.choice(user_list)
            keys = identities[u.true_user_id]
            leads.append(Lead(lead_id, keys.crm_email, keys.crm_phone, u.first_name, u.last_name, "converted", created))
        else:
            first, last = fake.first_name(), fake.last_name()
            email = f"{first}.{last}.{seq}@prospect.example".lower()
            phone = f"+1{rng.randint(2000000000, 9999999999)}"
            status = rng.choices(["new", "qualified"], weights=[0.7, 0.3])[0]
            leads.append(Lead(lead_id, email, phone, first, last, status, created))

    return leads[:n]
