# Repository Statistics

<!-- GENERATED FILE — do not edit by hand.
     Regenerate with: uv run python scripts/check_docs.py --write
     CI fails when this file and the repository disagree. -->

Every figure below is derived from the source at generation time. None is
typed in, which is the point: a statistics document maintained by hand goes
stale one commit after it is written and gives no sign that it has.

| | |
|---|---|
| Version | 1.1.0 |
| Ports (`core.interfaces`) | 29 |
| Application services | 13 |
| — of which publish events | 9 |
| Domain event types | 43 |
| — published to subscribers | 28 |
| — infrastructure-only (logged) | 10 |
| — defined but never constructed | 5 |
| Configuration variables (`CRAWLER_*`) | 90 |
| Source files (`src/`) | 141 |
| Test files (`tests/`) | 50 |
| Script files (`scripts/`) | 20 |
| Benchmark scripts | 17 |

## What the event categories mean

Domain events are defined in `crawler.core.events` and fall into three states,
and the distinction matters when reading the stream:

- **Published** events reach subscribers through the `EventPublisher` port,
  and are also emitted as a log record sharing the event's id.
- **Infrastructure-only** events are constructed inside adapters and become a
  log record and nothing else. Publishing is an application-layer act, and
  widening the stream to include them needs no new seam — only the same port,
  passed one layer down.
- **Never constructed** events are defined and built nowhere. They predate the
  subsystems that would have emitted them and were superseded before those
  subsystems were built. They are dead definitions, retained pending a
  decision to remove them rather than by oversight.

`docs/CURRENT_PROJECT_STATE.md` names which events are in which category, and
`scripts/check_docs.py` fails the build if a name is in the wrong list.

## Supported features

| Capability | Status |
|---|---|
| Distributed crawl execution across cooperating nodes | Implemented |
| Deterministic, derived domain ownership (consistent hashing) | Implemented |
| Cross-node work forwarding | Implemented |
| Cluster-wide URL deduplication (Redis-backed Bloom filter) | Implemented |
| URL normalisation | Implemented |
| Bounded priority frontier with deterministic ageing | Implemented |
| Durable frontier and crash recovery (opt-in) | Implemented |
| Per-domain token-bucket politeness | Implemented |
| Adaptive per-domain rate control (AIMD) | Implemented |
| HTTP fetching and HTML parsing | Implemented |
| `robots.txt` retrieval, caching, and enforcement | Implemented |
| `Crawl-delay` and `Retry-After` as politeness constraints | Implemented |
| Canonical URL handling (same-host only) | Implemented |
| Retry of transiently failed fetches | Implemented |
| Heartbeats, membership observation, failure detection, recovery | Implemented |
| Domain events with inline or queued dispatch | Implemented |
| Health, readiness, and metrics endpoints | Implemented |
| Startup validation and orderly shutdown | Implemented |
| Container image and development cluster | Implemented |

Out of scope by design — see `docs/PRD.md` §5: search indexing, ranking,
machine learning, JavaScript rendering, browser automation, and analytics.
