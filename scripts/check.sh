#!/usr/bin/env sh
# Runs every quality gate: sync, format check, lint, types, tests.
set -eu
cd "$(dirname "$0")/.."

uv sync
uv run ruff format --check src tests
uv run ruff check src tests
uv run mypy
uv run pytest

echo "All checks passed."
