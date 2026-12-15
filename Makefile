# TrustFlow - developer ergonomics. Run `make` for help.
VENV   := .venv
# Git Bash on Windows uses Scripts/, Linux/macOS use bin/.
BIN    := $(if $(wildcard $(VENV)/Scripts),$(VENV)/Scripts,$(VENV)/bin)
PYTHON ?= python

.DEFAULT_GOAL := help

.PHONY: help
help: ## Show this help
	@grep -E '^[a-z_-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

.PHONY: venv
venv: ## Create .venv and install dev requirements
	$(PYTHON) -m venv $(VENV)
	$(if $(wildcard $(VENV)/Scripts),$(VENV)/Scripts,$(VENV)/bin)/python -m pip install -r requirements-dev.txt

.PHONY: lint
lint: ## Ruff lint
	$(BIN)/ruff check .

.PHONY: test
test: ## Run pytest
	$(BIN)/pytest

.PHONY: fmt
fmt: ## Format with ruff
	$(BIN)/ruff format .
