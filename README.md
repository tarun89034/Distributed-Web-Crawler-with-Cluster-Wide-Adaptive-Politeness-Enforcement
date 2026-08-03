# Distributed Web Crawler

A horizontally scalable web crawler coordinated through Redis, consistent
hashing, and per-domain rate limiting.

**Status: Milestone 1 — architectural foundation.** The repository contains
the full layered/hexagonal skeleton (domain models, value objects, events,
ports, configuration, logging, composition root) with no crawling behaviour
yet. See [docs/Architecture.md](docs/Architecture.md) for the design.

## Requirements

- Python 3.13+
- [uv](https://docs.astral.sh/uv/)

## Quickstart

```sh
uv sync                          # create .venv and install dev tooling
uv run crawler check-config      # validate configuration from the environment
uv run pytest                    # run the test suite
```

Run every quality gate at once:

```sh
./scripts/check.sh               # POSIX
./scripts/check.ps1              # Windows
```

## Configuration

All configuration is read from `CRAWLER_*` environment variables through a
single abstraction (`crawler.core.config`); defaults are safe for local
development. Key variables:

| Variable | Default | Meaning |
|---|---|---|
| `CRAWLER_NODE_ID` | `node-local` | This node's cluster identity |
| `CRAWLER_MAX_DEPTH` | `6` | Maximum crawl depth from seeds |
| `CRAWLER_REDIS_HOST` / `CRAWLER_REDIS_PORT` | `localhost` / `6379` | Coordination backend |
| `CRAWLER_HEARTBEAT_INTERVAL_SECONDS` | `5.0` | Heartbeat emission period |
| `CRAWLER_HEARTBEAT_LIVENESS_TIMEOUT_SECONDS` | `15.0` | Silence before a node is declared dead |
| `CRAWLER_BLOOM_EXPECTED_ITEMS` | `10000000` | Bloom filter sizing |
| `CRAWLER_RATE_DEFAULT_RPS` | `1.0` | Default per-domain request rate |
| `CRAWLER_LOG_LEVEL` / `CRAWLER_LOG_FORMAT` | `INFO` / `json` | Structured logging |

The full set, with validation rules, lives in
`src/crawler/core/config/schema.py`.

## Repository layout

```
src/crawler/
  core/            pure domain: config, models, value objects, events,
                   exceptions, ports (Protocols), logging factory
  application/     services + use cases (constructor-injected skeletons)
  infrastructure/  adapters for the ports — filled in by later milestones
  presentation/    CLI and status surfaces
  bootstrap/       composition root (the only wiring location)
tests/             foundation tests: config, value objects, models, errors
docs/              architecture documentation
scripts/           quality-gate runners
```
