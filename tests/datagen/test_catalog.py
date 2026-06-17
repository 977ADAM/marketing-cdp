from cdp.datagen.config import GenConfig
from cdp.datagen.catalog import generate_products


def test_generates_requested_count_and_unique_ids():
    cfg = GenConfig(scale=0.01)  # 5 products
    products = generate_products(cfg, cfg.rng())
    assert len(products) == cfg.scaled(cfg.n_products)
    assert len({p.product_id for p in products}) == len(products)
    assert all(p.price > 0 for p in products)


def test_is_deterministic():
    cfg = GenConfig(scale=0.01)
    a = generate_products(cfg, cfg.rng())
    b = generate_products(cfg, cfg.rng())
    assert [p.product_id for p in a] == [p.product_id for p in b]
    assert [p.price for p in a] == [p.price for p in b]
