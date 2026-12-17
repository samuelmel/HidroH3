.PHONY: setup verify-env dbt-debug test lint ingest-ana ingest-inmet build-pilot export-geo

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
	@echo "Fase 1: ingestão ANA (CNARH, BHO 2017 5K, Q95%, ISH) a implementar em src/hidroh3/ingest/"

ingest-inmet:
	@echo "Fase 1: parser INMET em Polars a implementar em src/hidroh3/ingest/inmet_parser.py"

build-pilot:
	$(DBT) seed
	$(DBT) run

export-geo:
	@echo "Fase 3: exportação GeoParquet ordenado por ST_Hilbert"
