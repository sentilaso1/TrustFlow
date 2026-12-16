# TrustFlow - developer ergonomics. Run `make` for help.
VENV     := .venv
DBT_VENV := .venv-dbt
# Git Bash on Windows uses Scripts/, Linux/macOS use bin/.
BIN      := $(if $(wildcard $(VENV)/Scripts),$(VENV)/Scripts,$(VENV)/bin)
DBT_EXE   = $(if $(wildcard $(DBT_VENV)/Scripts),../$(DBT_VENV)/Scripts/dbt,../$(DBT_VENV)/bin/dbt)
PYTHON ?= python
PY     := $(if $(wildcard $(VENV)),$(BIN)/python,$(PYTHON))
SPARK_DRIVER_MEMORY ?= 4g
SERVICE   ?= yellow
SERVICES  ?= both
TARGET    ?= local
YEAR      ?= 2024
MONTH     ?= 1
MONTHS    ?= [1,2,3,4,5,6,7,8,9,10,11,12]
LAKE_ROOT ?= data/lake

COMPOSE_ENV := $(if $(wildcard .env),--env-file .env,)
COMPOSE     := docker compose $(COMPOSE_ENV) -f infra/docker-compose.yml
RUN_SERVICE  = $(if $(filter command line,$(origin SERVICE)),$(SERVICE),$(SERVICES))

.DEFAULT_GOAL := help

.PHONY: help
help: ## Show this help
	@grep -E '^[a-z0-9_-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-15s %s\n", $$1, $$2}'

.PHONY: venv
venv: ## Create .venv and install dev requirements
	$(PYTHON) -m venv $(VENV)
	$(if $(wildcard $(VENV)/Scripts),$(VENV)/Scripts,$(VENV)/bin)/python -m pip install -r requirements-dev.txt

.PHONY: lint
lint: ## Ruff lint
	$(BIN)/ruff check .

.PHONY: dictionary
dictionary: ## Generate DATA_DICTIONARY.md from contract
	$(PY) -m contract

.PHONY: check
check: ## Verify DATA_DICTIONARY.md matches contract
	$(PY) -m contract --check

.PHONY: test
test: ## Run pytest
	$(BIN)/pytest

.PHONY: test-docker
test-docker: ## Run lint, contract check, and pytest in Docker (Linux + Java 17)
	docker run --rm -v "$(CURDIR):/src:ro" python:3.12-slim-bookworm bash -c 'apt-get update -qq && apt-get install -y -qq openjdk-17-jre-headless >/dev/null && cp -r /src /w && cd /w && rm -rf .venv && pip install -q -r requirements-dev.txt && ruff check . && python -m contract --check && pytest -q'

.PHONY: sample-docker
sample-docker: ## Validate sample Parquet files in Docker and write DQ reports to docs/samples/
	docker run --rm -e PYTHONDONTWRITEBYTECODE=1 -e SPARK_DRIVER_MEMORY="$(SPARK_DRIVER_MEMORY)" -v "$(CURDIR):/src:rw" python:3.12-slim-bookworm bash -c 'apt-get update -qq && apt-get install -y -qq openjdk-17-jre-headless >/dev/null && cd /src && pip install -q pyspark==3.5.2 && python scripts/validate_sample.py --service yellow --year 2024 --month 1 --path data/sample/yellow_tripdata_2024-01.parquet --out docs/samples/ && python scripts/validate_sample.py --service fhvhv --year 2024 --month 1 --path data/sample/fhvhv_tripdata_2024-01.parquet --out docs/samples/'

.PHONY: glue-artifacts
glue-artifacts: ## Build deterministic Glue artifacts under dist/glue/
	$(PY) scripts/build_glue_artifacts.py

.PHONY: job-local
job-local: ## Run Glue ETL job locally (SERVICE, YEAR, MONTH, LAKE_ROOT, optional RUN_ID)
	SPARK_DRIVER_MEMORY="$(SPARK_DRIVER_MEMORY)" $(PY) scripts/run_job_local.py --service $(SERVICE) --year $(YEAR) --month $(MONTH) --lake-root $(LAKE_ROOT)$(if $(RUN_ID), --run-id $(RUN_ID),)

.PHONY: db-up
db-up: ## Start local PostgreSQL warehouse container
	$(COMPOSE) up -d postgres

.PHONY: db-down
db-down: ## Stop local PostgreSQL warehouse container
	$(COMPOSE) down

.PHONY: load-local
load-local: ## Load curated month into local PostgreSQL (requires PG_DSN; SERVICE, YEAR, MONTH, LAKE_ROOT)
	$(PY) -m loader --backend postgres --service $(SERVICE) --year $(YEAR) --month $(MONTH) --lake-root $(LAKE_ROOT)$(if $(RUN_ID), --run-id $(RUN_ID),)

.PHONY: load-bases-local
load-bases-local: ## Load the FHV base reference CSV into local PostgreSQL (requires PG_DSN; LAKE_ROOT)
	$(PY) -m loader --backend postgres --dataset fhv_bases --lake-root $(LAKE_ROOT)

.PHONY: dbt-venv
dbt-venv: ## Create .venv-dbt and install dbt requirements
	$(PYTHON) -m venv $(DBT_VENV)
	@if [ -d "$(DBT_VENV)/Scripts" ]; then \
		$(DBT_VENV)/Scripts/python -m pip install -r dbt/requirements.txt; \
	else \
		$(DBT_VENV)/bin/python -m pip install -r dbt/requirements.txt; \
	fi

.PHONY: dbt-build
dbt-build: ## Run dbt seed, snapshot, and build against local PostgreSQL
	cd dbt && $(DBT_EXE) seed --profiles-dir . --target postgres && $(DBT_EXE) snapshot --profiles-dir . --target postgres && $(DBT_EXE) build --profiles-dir . --target postgres

.PHONY: dbt-docs
dbt-docs: ## Generate the static dbt docs site (needs a built local PostgreSQL warehouse)
	cd dbt && $(DBT_EXE) docs generate --static --profiles-dir . --target postgres
	@echo "Static docs: dbt/target/static_index.html"

.PHONY: airflow-up
airflow-up: ## Build and start the local Airflow stack (UI on http://localhost:8088)
	mkdir -p $(LAKE_ROOT)
	$(COMPOSE) up -d --build

.PHONY: airflow-down
airflow-down: ## Stop the local Airflow stack
	$(COMPOSE) down

.PHONY: airflow-logs
airflow-logs: ## Follow logs from Airflow services
	$(COMPOSE) logs -f airflow-apiserver airflow-scheduler airflow-dag-processor airflow-triggerer

.PHONY: obs-up
obs-up: ## Start local observability stack (StatsD exporter, Prometheus :9090, Grafana :3000)
	$(COMPOSE) up -d statsd-exporter prometheus grafana

.PHONY: obs-backfill
obs-backfill: ## Backfill ops.* warehouse tables from existing lake run summaries and DQ reports
	$(if $(wildcard .env),set -a && . ./.env && set +a && ,)$(PY) scripts/backfill_ops_history.py --lake-root $(LAKE_ROOT)

.PHONY: run-month
run-month: ## Trigger trustflow_monthly (TARGET, SERVICES/SERVICE, YEAR, MONTH)
	$(COMPOSE) exec airflow-scheduler airflow dags trigger trustflow_monthly --conf '{"target":"$(TARGET)","service":"$(RUN_SERVICE)","year":$(YEAR),"month":$(MONTH)}'

.PHONY: backfill-2024
backfill-2024: ## Trigger trustflow_backfill_2024 (TARGET, SERVICES/SERVICE, MONTHS)
	$(COMPOSE) exec airflow-scheduler airflow dags trigger trustflow_backfill_2024 --conf '{"target":"$(TARGET)","services":"$(RUN_SERVICE)","months":$(MONTHS)}'

.PHONY: fmt
fmt: ## Format with ruff
	$(BIN)/ruff format .
