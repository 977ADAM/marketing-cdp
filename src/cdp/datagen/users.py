from __future__ import annotations

import random
from datetime import timedelta

from faker import Faker

from cdp.datagen.config import CHANNELS, GenConfig
from cdp.datagen.models import User


def _weighted_choice(rng: random.Random, items, weights):
    return rng.choices(items, weights=weights, k=1)[0]


def generate_users(cfg: GenConfig, rng: random.Random) -> list[User]:
    fake = Faker()
    Faker.seed(cfg.seed)
    n = cfg.scaled(cfg.n_users)
    span_days = (cfg.end_date - cfg.start_date).days

    arch_names = list(cfg.archetypes)
    arch_weights = [cfg.archetypes[a].share for a in arch_names]

    users: list[User] = []
    for i in range(1, n + 1):
        archetype = _weighted_choice(rng, arch_names, arch_weights)
        channel = _weighted_choice(rng, list(CHANNELS), list(cfg.channel_weights[archetype]))
        first = fake.first_name()
        last = fake.last_name()
        email = f"{first}.{last}.{i}@example.com".lower()
        phone = f"+1{rng.randint(2000000000, 9999999999)}"
        reg = cfg.start_date + timedelta(days=rng.randint(0, span_days))
        users.append(
            User(
                true_user_id=f"U{i:06d}",
                first_name=first,
                last_name=last,
                email=email,
                phone=phone,
                registration_date=reg,
                channel=channel,
                city=fake.city(),
                archetype=archetype,
            )
        )
    return users
