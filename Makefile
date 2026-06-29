.PHONY: up down init gen jars test

jars:
	./scripts/download_jars.sh

gen:
	uv run python -m cdp.datagen.generate --out data/raw --scale 0.02

up: jars
	docker compose up -d --build

down:
	docker compose down

init:
	docker compose exec airflow-scheduler airflow tasks test cdp_ingestion init_schema 2025-06-17

test:
	uv run pytest
