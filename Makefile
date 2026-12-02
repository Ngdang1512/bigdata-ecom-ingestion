.PHONY: help build shell test smoke full charts clean-outputs

help:
	@echo "make build         Build the Docker image"
	@echo "make test          Run unit tests inside Docker"
	@echo "make smoke         Run a 20k-event end-to-end smoke test"
	@echo "make full          Run the full 1,000,000-event pipeline"
	@echo "make charts        Rebuild charts/report from existing KPI outputs"
	@echo "make shell         Open a shell in the pipeline container"
	@echo "make clean-outputs Remove generated data, charts and report"

build:
	docker compose build pipeline

shell:
	docker compose run --rm pipeline bash

test:
	docker compose run --rm pipeline pytest -q

smoke:
	docker compose run --rm pipeline ./src/run_pipeline.sh \
		--events 20000 --users 2000 --products 300 --days 7

full:
	docker compose run --rm pipeline ./src/run_pipeline.sh \
		--events 1000000 --users 20000 --products 2000 --days 30

charts:
	docker compose run --rm pipeline ./src/run_pipeline.sh \
		--skip-generate --skip-clean --skip-kpi

clean-outputs:
	rm -rf data/raw/events_raw data/processed/events_clean data/processed/rejected
	rm -f data/raw/generation_stats.json data/analytics/*.csv data/analytics/*.json
	rm -f docs/figures/*.png docs/ANALYTICS_RESULTS.md
