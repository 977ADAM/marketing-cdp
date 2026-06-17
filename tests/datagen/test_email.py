from cdp.datagen.config import GenConfig
from cdp.datagen.users import generate_users
from cdp.datagen.email import generate_email


def _fixtures(scale=0.02):
    cfg = GenConfig(scale=scale)
    rng = cfg.rng()
    users = generate_users(cfg, rng)
    return cfg, users, rng


def test_campaign_count():
    cfg, users, rng = _fixtures()
    campaigns, events = generate_email(cfg, users, rng)
    assert len(campaigns) == cfg.scaled(cfg.n_campaigns)


def test_funnel_sent_ge_open_ge_click():
    cfg, users, rng = _fixtures()
    campaigns, events = generate_email(cfg, users, rng)
    sent = sum(1 for e in events if e.event_type == "sent")
    opened = sum(1 for e in events if e.event_type == "open")
    clicked = sum(1 for e in events if e.event_type == "click")
    assert sent >= opened >= clicked
    assert clicked > 0


def test_events_reference_known_campaigns():
    cfg, users, rng = _fixtures()
    campaigns, events = generate_email(cfg, users, rng)
    valid = {c.campaign_id for c in campaigns}
    assert all(e.campaign_id in valid for e in events)
