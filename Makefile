.DEFAULT_GOAL := help
SHELL := /bin/bash

COMPOSE ?= docker compose
DSN ?= postgresql://du_etl:du_etl_password@localhost:5432/du

.PHONY: help
help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

# --- local development -------------------------------------------------------

.PHONY: install
install: ## Install the package with dev dependencies
	python -m pip install -e ".[dev]"

.PHONY: lint
lint: ## Run ruff and mypy
	ruff check src tests
	ruff format --check src tests
	mypy src tests

.PHONY: format
format: ## Auto-format and fix what can be fixed
	ruff format src tests
	ruff check --fix src tests

.PHONY: test
test: ## Run unit tests only (no database needed)
	pytest tests/unit -q

.PHONY: test-all
test-all: up-db ## Run every test, including integration, with coverage
	TEST_DATABASE_URL="$(DSN)" pytest -q --cov --cov-report=term-missing

# --- docker ------------------------------------------------------------------

.PHONY: up-db
up-db: ## Start Postgres and wait for it to be healthy
	$(COMPOSE) up -d --wait postgres

.PHONY: run
run: ## Build and run the pipeline once in Docker
	$(COMPOSE) run --rm --build etl

.PHONY: scheduler
scheduler: ## Run the daily scheduler loop locally
	$(COMPOSE) --profile scheduler up -d --build scheduler

.PHONY: test-docker
test-docker: ## Run the full suite inside the container
	$(COMPOSE) --profile test run --rm --build tests

.PHONY: adminer
adminer: ## Browse the database at http://localhost:8080
	$(COMPOSE) --profile tools up -d adminer

.PHONY: logs
logs: ## Tail logs from every running service
	$(COMPOSE) logs -f

.PHONY: down
down: ## Stop everything and delete the database volume
	$(COMPOSE) --profile scheduler --profile test --profile tools down -v

# --- operations --------------------------------------------------------------

.PHONY: migrate
migrate: ## Apply pending migrations
	$(COMPOSE) run --rm etl migrate

.PHONY: status
status: ## Show the anchor, freshness and recent runs
	$(COMPOSE) run --rm etl status

.PHONY: backfill
backfill: ## Backfill a period: make backfill START=2026-09-01 END=2026-09-02
	@test -n "$(START)" || (echo "START is required, e.g. START=2026-09-01"; exit 1)
	@test -n "$(END)"   || (echo "END is required, e.g. END=2026-09-02"; exit 1)
	$(COMPOSE) run --rm etl backfill --start "$(START)" --end "$(END)"

.PHONY: psql
psql: ## Open a psql shell against the local database
	$(COMPOSE) exec postgres psql -U du_etl -d du

# --- infrastructure ----------------------------------------------------------

.PHONY: tf-fmt
tf-fmt: ## Format and validate the Terraform
	terraform -chdir=terraform fmt -recursive
	terraform -chdir=terraform init -backend=false
	terraform -chdir=terraform validate

.PHONY: tf-plan
tf-plan: ## Plan against a tfvars file: make tf-plan VARS=envs/dev.tfvars
	terraform -chdir=terraform plan -var-file="$(VARS)"
