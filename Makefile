.DEFAULT_GOAL := help
.PHONY: help setup run report test lint format typecheck ci clean

help: ## Show this list
	@awk 'BEGIN {FS = ":.*## "} /^[a-z-]+:.*## / {printf "  %-10s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

setup: ## Install the locked dependencies
	uv sync --locked

run: ## Download, check and load; writes data/ and results/
	uv run largest-banks run

report: ## Draw the charts and fill in the tables of the README from results/
	uv run largest-banks report

test: ## Run the tests with coverage (no network needed)
	uv run pytest --cov

lint: ## Check style and formatting
	uv run ruff check .
	uv run ruff format --check .

format: ## Fix style and formatting
	uv run ruff check --fix .
	uv run ruff format .

typecheck: ## Check the types
	uv run mypy

ci: lint typecheck test ## Everything that CI checks

clean: ## Remove the downloads and the database
	rm -rf data
