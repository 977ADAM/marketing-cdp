from cdp.datagen.config import GenConfig
from cdp.datagen.users import generate_users


def test_count_and_unique_ids():
    cfg = GenConfig(scale=0.01)  # 1000 users
    users = generate_users(cfg, cfg.rng())
    assert len(users) == cfg.scaled(cfg.n_users)
    assert len({u.true_user_id for u in users}) == len(users)


def test_archetype_shares_roughly_match_config():
    cfg = GenConfig(scale=0.05)  # 5000 users for a stable ratio
    users = generate_users(cfg, cfg.rng())
    n = len(users)
    for name, arch in cfg.archetypes.items():
        share = sum(1 for u in users if u.archetype == name) / n
        assert abs(share - arch.share) < 0.05  # within 5pp


def test_channels_are_valid_and_dates_in_range():
    cfg = GenConfig(scale=0.01)
    users = generate_users(cfg, cfg.rng())
    valid = {"google_ads", "facebook_ads", "organic", "email", "linkedin"}
    assert all(u.channel in valid for u in users)
    assert all(cfg.start_date <= u.registration_date <= cfg.end_date for u in users)
