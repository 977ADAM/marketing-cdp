from cdp.datagen.config import GenConfig
from cdp.datagen.generate import run


def test_run_writes_expected_layout(tmp_path):
    cfg = GenConfig(scale=0.01)
    summary = run(cfg, tmp_path)

    assert (tmp_path / "users" / "users.csv").exists()
    assert (tmp_path / "products" / "products.csv").exists()
    assert (tmp_path / "crm" / "leads.csv").exists()
    assert (tmp_path / "email" / "campaigns.csv").exists()
    assert list((tmp_path / "website_events").glob("events_*.csv"))
    assert list((tmp_path / "orders").glob("orders_*.csv"))
    assert list((tmp_path / "orders").glob("order_items_*.csv"))
    assert list((tmp_path / "email").glob("email_events_*.csv"))

    assert summary["users"] == cfg.scaled(cfg.n_users)
    assert summary["orders"] == summary["purchase_events"]


def test_run_is_deterministic(tmp_path):
    cfg = GenConfig(scale=0.01)
    s1 = run(cfg, tmp_path / "a")
    s2 = run(cfg, tmp_path / "b")
    assert s1 == s2
