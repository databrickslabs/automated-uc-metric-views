.DEFAULT_GOAL := help

PYTHON ?= .venv/bin/python

help: ## Show the targets
	@awk 'BEGIN {FS = ":.*## "} /^[a-zA-Z_-]+:.*## / {printf "  \033[36m%-10s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

dev: ## Create .venv (Python 3.11) with the development dependencies, and install the frontend packages
	uv venv --python 3.11 .venv
	uv pip install --python $(PYTHON) -r requirements-dev.txt
	cd app/frontend && npm ci

fmt: ## Format and auto-fix the Python code
	$(PYTHON) -m ruff format .
	$(PYTHON) -m ruff check . --fix

lint: ## Check formatting, lint and types without changing files
	$(PYTHON) -m ruff format --check .
	$(PYTHON) -m ruff check .
	$(PYTHON) -m mypy

test: ## Unit tests with coverage, then the wall-clock budget tests without coverage
	$(PYTHON) -m pytest -q tests/unit -m "not timing" --cov --cov-report=term --cov-report=xml --cov-fail-under=83
	$(PYTHON) -m pytest -q tests/unit -m timing

integration: ## Integration tests against a workspace (environment in CONTRIBUTING.md)
	$(PYTHON) -m pytest -q tests/integration

frontend: ## Lint and build the React frontend
	cd app/frontend && npm run lint && npm run build

validate: ## Validate the bundle (needs a Databricks CLI profile)
	databricks bundle validate

clean: ## Remove the virtual environment, caches and coverage data
	rm -fr .venv .mypy_cache .pytest_cache .ruff_cache .coverage coverage.xml htmlcov
	find . -name __pycache__ -not -path "./app/frontend/node_modules/*" -prune -exec rm -fr {} +

.PHONY: help dev fmt lint test integration frontend validate clean
