# TrustFlow - developer ergonomics. Run `make` for help.
VENV   := .venv
# Git Bash on Windows uses Scripts/, Linux/macOS use bin/.
BIN    := $(if $(wildcard $(VENV)/Scripts),$(VENV)/Scripts,$(VENV)/bin)
PYTHON ?= python
PY     := $(if $(wildcard $(VENV)),$(BIN)/python,$(PYTHON))
SPARK_DRIVER_MEMORY ?= 4g

.DEFAULT_GOAL := help

.PHONY: help
help: ## Show this help
	@grep -E '^[a-z_-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'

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

.PHONY: fmt
fmt: ## Format with ruff
	$(BIN)/ruff format .
