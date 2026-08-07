#!/usr/bin/env sh
# Runs every quality gate, in the order CI runs them.
#
# The order matters when one fails: formatting before linting before types
# before tests means the first failure you see is the cheapest one to fix.
# The documentation check is last because it is the only gate that can fail
# on a change to a Markdown file alone.
set -eu
cd "$(dirname "$0")/.."

uv sync
uv run ruff format --check src tests scripts
uv run ruff check src tests scripts
uv run mypy
# Coverage is measured here rather than in `addopts`, so the gate runs it
# and a contributor iterating on one test does not pay for it every time.
# `--cov` alone applies the `fail_under` in pyproject.toml.
uv run pytest --cov
uv run python scripts/check_docs.py

echo "All checks passed."
