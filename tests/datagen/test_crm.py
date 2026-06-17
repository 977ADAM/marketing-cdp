from cdp.datagen.config import GenConfig
from cdp.datagen.users import generate_users
from cdp.datagen.identities import build_identities
from cdp.datagen.crm import generate_leads


def _fixtures(scale=0.02):
    cfg = GenConfig(scale=scale)
    rng = cfg.rng()
    users = generate_users(cfg, rng)
    ids = build_identities(cfg, users, rng)
    return cfg, users, ids, rng


def test_count_and_unique_lead_ids():
    cfg, users, ids, rng = _fixtures()
    leads = generate_leads(cfg, users, ids, rng)
    assert len(leads) == cfg.scaled(cfg.n_leads)
    assert len({l.lead_id for l in leads}) == len(leads)


def test_some_leads_converted_and_match_user_emails():
    cfg, users, ids, rng = _fixtures()
    leads = generate_leads(cfg, users, ids, rng)
    converted = [l for l in leads if l.status == "converted"]
    user_emails = {k.crm_email for k in ids.values()}
    assert converted
    assert any(l.email in user_emails for l in converted)


def test_duplicates_present():
    cfg, users, ids, rng = _fixtures()
    leads = generate_leads(cfg, users, ids, rng)
    emails = [l.email for l in leads]
    assert len(emails) > len(set(emails))  # at least some duplicate emails
