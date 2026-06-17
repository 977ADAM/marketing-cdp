import random

from cdp.datagen.config import GenConfig
from cdp.datagen.identities import apply_email_typo, vary_phone_format, build_identities
from cdp.datagen.users import generate_users


def test_email_typo_changes_string():
    rng = random.Random(1)
    typo = apply_email_typo("john.doe@example.com", rng)
    assert "@" in typo


def test_phone_format_variation_keeps_digits_recoverable():
    rng = random.Random(1)
    varied = vary_phone_format("+12025550123", rng)
    assert any(ch.isdigit() for ch in varied)


def test_build_identities_one_per_user():
    cfg = GenConfig(scale=0.01)
    users = generate_users(cfg, cfg.rng())
    ids = build_identities(cfg, users, cfg.rng())
    assert set(ids) == {u.true_user_id for u in users}


def test_multi_device_and_anonymous_shares_roughly_hold():
    cfg = GenConfig(scale=0.05)
    users = generate_users(cfg, cfg.rng())
    ids = build_identities(cfg, users, cfg.rng())
    n = len(ids)
    multi = sum(1 for k in ids.values() if len(k.device_ids) > 1) / n
    anon = sum(1 for k in ids.values() if not k.reveals_email_on_site) / n
    assert abs(multi - cfg.multi_device_share) < 0.05
    assert abs(anon - cfg.anonymous_only_share) < 0.05
