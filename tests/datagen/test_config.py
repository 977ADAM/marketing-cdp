from datetime import date
from cdp.datagen.config import GenConfig


def test_defaults_match_spec():
    cfg = GenConfig()
    assert cfg.n_users == 100_000
    assert cfg.n_products == 500
    assert cfg.n_events == 1_000_000
    assert cfg.start_date == date(2025, 6, 17)
    assert cfg.end_date == date(2026, 6, 17)
    assert abs(sum(a.share for a in cfg.archetypes.values()) - 1.0) < 1e-9


def test_scale_reduces_volumes():
    cfg = GenConfig(scale=0.1)
    assert cfg.scaled(cfg.n_users) == 10_000
    assert cfg.scaled(cfg.n_events) == 100_000


def test_rng_is_deterministic():
    a = GenConfig(seed=42).rng()
    b = GenConfig(seed=42).rng()
    assert [a.random() for _ in range(5)] == [b.random() for _ in range(5)]
