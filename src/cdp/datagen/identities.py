from __future__ import annotations

import random
import uuid

from cdp.datagen.config import GenConfig
from cdp.datagen.models import IdentityKeys, User


def apply_email_typo(email: str, rng: random.Random) -> str:
    local, _, domain = email.partition("@")
    choice = rng.randint(0, 2)
    if choice == 0 and domain.endswith(".com"):
        domain = domain[:-1]            # ".com" -> ".co" (truncated TLD)
    elif choice == 1:
        local = local + "."             # trailing dot in local part
    else:
        domain = domain.replace(".com", ".cm")  # common ".cm" fat-finger
    return f"{local}@{domain}"


def vary_phone_format(phone: str, rng: random.Random) -> str:
    digits = [c for c in phone if c.isdigit()]
    style = rng.randint(0, 2)
    if style == 0:
        return "-".join(["".join(digits[:1]), "".join(digits[1:4]), "".join(digits[4:7]), "".join(digits[7:])])
    if style == 1:
        return f"({''.join(digits[1:4])}) {''.join(digits[4:7])}-{''.join(digits[7:])}"
    return "".join(digits)


def _device_id(rng: random.Random) -> str:
    return uuid.UUID(int=rng.getrandbits(128)).hex[:16]


def build_identities(cfg: GenConfig, users: list[User], rng: random.Random) -> dict[str, IdentityKeys]:
    out: dict[str, IdentityKeys] = {}
    for u in users:
        n_devices = 2 if rng.random() < cfg.multi_device_share else 1
        anon_ids = [_device_id(rng) for _ in range(n_devices)]
        dev_ids = [_device_id(rng) for _ in range(n_devices)]
        reveals = rng.random() >= cfg.anonymous_only_share

        crm_email = apply_email_typo(u.email, rng) if rng.random() < cfg.email_typo_share else u.email
        order_email = apply_email_typo(u.email, rng) if rng.random() < cfg.email_typo_share else u.email
        crm_phone = vary_phone_format(u.phone, rng) if rng.random() < cfg.phone_typo_share else u.phone
        order_phone = vary_phone_format(u.phone, rng) if rng.random() < cfg.phone_typo_share else u.phone

        out[u.true_user_id] = IdentityKeys(
            true_user_id=u.true_user_id,
            anonymous_ids=anon_ids,
            device_ids=dev_ids,
            reveals_email_on_site=reveals,
            site_email=u.email if reveals else None,
            crm_email=crm_email,
            crm_phone=crm_phone,
            order_email=order_email,
            order_phone=order_phone,
            marketing_email=u.email,
        )
    return out
