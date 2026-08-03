# Distributed Web Crawler

A horizontally scalable web crawler coordinated through Redis, consistent
hashing, and per-domain rate limiting.

**Status: Milestone 2 — deterministic domain ownership.** On top of the
layered/hexagonal foundation, the consistent-hash ring is complete: every
node independently computes the same domain→node assignment, with minimal
reassignment when the cluster changes size. No fetching, persistence, or
failure detection yet. See [docs/Architecture.md](docs/Architecture.md) for
the design.

## Why consistent hashing (and why not modulo)

The naive assignment is `owner = nodes[hash(domain) % len(nodes)]`. It
balances well but the divisor *is* the cluster size, so changing the cluster
changes nearly every assignment:

| Cluster change | Modulo | Consistent hashing |
|---|---|---|
| 5 → 6 nodes | ~83% of domains move | **15.5%** (measured, 10k domains) |
| 6 → 5 nodes | ~83% of domains move | **15.5%** |

For a crawler, an 83% reshuffle means almost the whole frontier changes
hands on every scale event: re-fetching at scale, duplicated work, and
per-domain politeness and cache state invalidated cluster-wide.

Consistent hashing puts nodes and domains on one circular keyspace and gives
each domain to the first node clockwise from it. Adding a node captures only
the arcs just before its own positions — so only ~`1/N` of domains move, and
they move *onto the new node only*, never between two existing nodes. Each
node is replicated across 128 virtual nodes to keep those arcs even
(measured load spread: 216% of fair share with 1 virtual node, 20% with
128). Lookups are a binary search — O(log(N·V)), ~2 µs.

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

Benchmark the hash ring (10k domains across 3/6/12 nodes):

```sh
uv run python scripts/benchmark_hashring.py
```

## Inspecting the ring

`RingVisualizer` renders any `RingSnapshot` as ASCII — for debugging now and
status endpoints later. It reads the snapshot only, never the ring:

```python
from crawler.presentation.status import RingVisualizer

visualizer = RingVisualizer(ring.snapshot())
print(visualizer.pretty(max_entries=4))   # spaced-out ring walk
print(visualizer.compact())               # one dense line per replica
print(visualizer.summary())               # aggregate statistics
visualizer.validate()                     # empty / duplicate / unsorted findings
```

```
=================================================

Consistent Hash Ring

-------------------------------------------------

02370143
    ↓
node-00 (vn-2)

05118793
    ↓
node-02 (vn-1)

...
(7 more virtual nodes)

=================================================
```

Positions are 256-bit integers, so they are scaled into a fixed-width
8-digit label that preserves ordering. Golden files for the rendered output
live in `tests/golden/`; regenerate with
`uv run python scripts/render_ring_golden.py`.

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
| `CRAWLER_HASH_RING_VIRTUAL_NODES` | `128` | Ring positions per physical node |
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
  infrastructure/  adapters for the ports
    hashing/       consistent hash ring, hash functions, ownership resolver
    persistence/   filled in by later milestones
    http/          ''
    scheduling/    ''
    messaging/     ''
  presentation/
    cli/           `crawler` console script
    status/        RingVisualizer — ASCII ring rendering
  bootstrap/       composition root (the only wiring location)
tests/             config, value objects, models, errors, hash ring,
                   ownership, visualization (+ golden/ fixtures)
docs/              architecture documentation
scripts/           quality-gate runners, hash-ring benchmark, golden renderer
```
