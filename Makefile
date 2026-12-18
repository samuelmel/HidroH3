.PHONY: setup verify-env dbt-debug test lint ingest-ana ingest-inmet build-silver build-pilot export-geo build-dashboard graficos dagster-dev list-regions

UV := uv
DBT_DIR := dbt_hidroh3
DBT := cd $(DBT_DIR) && $(UV) run dbt --profiles-dir .

setup:
	$(UV) sync --extra dev

verify-env:
	$(UV) run python -m hidroh3.verify_env

dbt-debug:
	$(DBT) debug

test:
	$(UV) run pytest
	$(DBT) test

lint:
	$(UV) run ruff check src tests

ingest-ana:
	$(UV) run python -m hidroh3.ingest.ana_hydro

ingest-inmet:
	$(UV) run python -m hidroh3.ingest.inmet_parser

build-silver:
	$(UV) run python -m hidroh3.spatial.h3_bridges

build-pilot:
	$(UV) run python -m hidroh3.spatial.h3_bridges
	$(UV) run python -m hidroh3.spatial.hydro_demand
	$(DBT) seed
	$(DBT) run

export-geo:
	$(UV) run python -m hidroh3.spatial.export_gold

build-dashboard:
	$(UV) run python -m hidroh3.app.build_dashboard

graficos:
	$(UV) run python scripts/gerar_graficos.py

dagster-dev:
	$(UV) run dagster dev -m orchestration.dagster_app.definitions

list-regions:
	$(UV) run python -m hidroh3.spatial.national_batch --list
