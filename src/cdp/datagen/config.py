from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import date


@dataclass(frozen=True)
class Archetype:
    name: str
    share: float
    sessions_mu: float       # avg website sessions over the year
    advance: tuple[float, float, float, float]  # P(advance) page->product->cart->checkout->purchase
    aov_mu: float            # avg order value (currency units)
    open_rate: float         # email open probability
    click_rate: float        # email click probability (given open)
    recency_bias: float      # 0..1, higher = more recent activity weighting


DEFAULT_ARCHETYPES = {
    a.name: a
    for a in [
        Archetype("champions", 0.08, 40, (0.75, 0.65, 0.70, 0.85), 180, 0.60, 0.30, 0.95),
        Archetype("loyal", 0.22, 18, (0.65, 0.50, 0.55, 0.70), 110, 0.45, 0.20, 0.80),
        Archetype("promising", 0.30, 8, (0.55, 0.35, 0.40, 0.55), 80, 0.30, 0.12, 0.65),
        Archetype("at_risk", 0.25, 5, (0.45, 0.25, 0.30, 0.45), 70, 0.12, 0.04, 0.25),
        Archetype("window_shoppers", 0.15, 6, (0.40, 0.20, 0.10, 0.15), 50, 0.08, 0.02, 0.40),
    ]
}

CHANNELS = ("google_ads", "facebook_ads", "organic", "email", "linkedin")
# Per-archetype channel weights (linkedin skews to high-value champions/loyal).
CHANNEL_WEIGHTS = {
    "champions": (0.20, 0.15, 0.20, 0.15, 0.30),
    "loyal": (0.22, 0.18, 0.25, 0.20, 0.15),
    "promising": (0.30, 0.25, 0.25, 0.15, 0.05),
    "at_risk": (0.28, 0.30, 0.30, 0.10, 0.02),
    "window_shoppers": (0.35, 0.35, 0.25, 0.04, 0.01),
}


@dataclass(frozen=True)
class GenConfig:
    seed: int = 20260617
    scale: float = 1.0
    n_users: int = 100_000
    n_products: int = 500
    n_events: int = 1_000_000
    n_leads: int = 30_000
    n_campaigns: int = 50
    start_date: date = date(2025, 6, 17)
    end_date: date = date(2026, 6, 17)

    # noise parameters (shares)
    anonymous_only_share: float = 0.15
    email_typo_share: float = 0.05
    phone_typo_share: float = 0.10
    multi_device_share: float = 0.20
    crm_duplicate_share: float = 0.03
    lead_conversion_share: float = 0.40  # share of leads that map to a real user

    archetypes: dict[str, Archetype] = field(default_factory=lambda: dict(DEFAULT_ARCHETYPES))
    channel_weights: dict[str, tuple] = field(default_factory=lambda: dict(CHANNEL_WEIGHTS))

    def scaled(self, n: int) -> int:
        return max(1, round(n * self.scale))

    def rng(self) -> random.Random:
        return random.Random(self.seed)
