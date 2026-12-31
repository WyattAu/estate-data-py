# estate-data-py - estate verbs (CI mirrors these)

PY ?= python3

.PHONY: test lint fmt fmt-check ci clean

test:
	$(PY) -m pytest -q

lint:
	ruff check src tests

fmt:
	ruff format src tests

fmt-check:
	ruff format --check src tests

ci: fmt-check lint test

clean:
	rm -rf .pytest_cache .ruff_cache **/__pycache__
