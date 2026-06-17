
## Data Generator (sub-project #1)

Generates synthetic, connected marketing source data as partitioned CSVs.

```bash
# fast dev run (~2% scale)
uv run python -m cdp.datagen.generate --scale 0.02 --out data/raw

# full run (100k users, 1M events, 100k orders)
uv run python -m cdp.datagen.generate --out data/raw
```

Output layout: `data/raw/{users,products,website_events,crm,email,orders}/`.
See `docs/superpowers/specs/2026-06-17-data-generator-design.md` for the design.
