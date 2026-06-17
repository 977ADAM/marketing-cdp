from __future__ import annotations

import random

from cdp.datagen.config import GenConfig
from cdp.datagen.models import Product

CATEGORIES = ("electronics", "books", "home", "fashion", "beauty", "sports", "toys")


def generate_products(cfg: GenConfig, rng: random.Random) -> list[Product]:
    n = cfg.scaled(cfg.n_products)
    products: list[Product] = []
    for i in range(1, n + 1):
        category = rng.choice(CATEGORIES)
        price = round(rng.uniform(5, 500), 2)
        products.append(
            Product(
                product_id=f"P{i:05d}",
                name=f"{category.capitalize()} item {i}",
                category=category,
                price=price,
            )
        )
    return products
