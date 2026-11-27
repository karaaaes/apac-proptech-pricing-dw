.PHONY: build up down seed ingest-pg ingest-api ingest dbt-deps dbt-snapshot dbt-run dbt-test lint simulate-day2

build:
	docker compose build

up:
	docker compose up -d postgres

down:
	docker compose down -v

seed:
	docker compose run --rm extractor python -m src.seed_postgres

ingest-pg:
	docker compose run --rm extractor python -m src.pipelines.postgres_to_bq

ingest-api:
	docker compose run --rm extractor python -m src.pipelines.external_apis

ingest: ingest-pg ingest-api

dbt-deps:
	docker compose run --rm dbt dbt deps --profiles-dir /app/dbt

dbt-snapshot:
	docker compose run --rm dbt dbt snapshot --profiles-dir /app/dbt

dbt-run:
	docker compose run --rm dbt dbt run --profiles-dir /app/dbt

dbt-test:
	docker compose run --rm dbt dbt test --profiles-dir /app/dbt

lint:
	docker compose run --rm dbt sqlfluff lint /app/dbt/models --dialect bigquery

simulate-day2:
	docker compose run --rm extractor python -m src.simulate_price_changes