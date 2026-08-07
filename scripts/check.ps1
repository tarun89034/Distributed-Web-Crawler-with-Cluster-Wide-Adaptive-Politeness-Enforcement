# Runs every quality gate, in the order CI runs them.
$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")

uv sync
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

uv run ruff format --check src tests scripts
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

uv run ruff check src tests scripts
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

uv run mypy
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

# Coverage is measured here rather than in `addopts`, so the gate runs it
# and a contributor iterating on one test does not pay for it every time.
uv run pytest --cov
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

uv run python scripts/check_docs.py
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

Write-Output "All checks passed."
