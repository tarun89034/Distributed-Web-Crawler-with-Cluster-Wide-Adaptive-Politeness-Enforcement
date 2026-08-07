# Changelog

All notable changes to this project are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project
follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

**What "public API" means for this project**, since semantic versioning is
only meaningful once that is stated: the ports in `crawler.core.interfaces`,
the models in `crawler.core.models`, the `CRAWLER_*` configuration variables,
the CLI commands and their exit codes, and the `/health`, `/ready`, and
`/metrics` surfaces. A breaking change to any of those is a major release.
Metric *names* are included; log message text is not.

## [Unreleased]

Nothing yet.

## [1.1.0] — 2026-08-07

Canonical URL handling — the last capability on the roadmap — and the
finalization of the repository for long-term maintenance. The project is
feature complete; no implementation milestones remain.

### Added

- **SSRF protection.** The crawler refuses to connect to non-public
  addresses — loopback, RFC 1918, link-local (including `169.254.169.254`),
  multicast, unspecified, and IPv6 unique-local. **On by default.** The check
  is on the *resolved* address rather than the URL text, in two places that
  are each necessary: a guarded resolver covering every hostname and every
  redirect hop, and a literal-address check in the fetcher for hosts aiohttp
  resolves by short-circuiting the resolver. A refusal is a permanent
  `BlockedAddressError`, never retried, and is not counted against the site's
  rate.
- `CRAWLER_HTTP_ALLOW_PRIVATE_ADDRESSES` (default `false`) turns the guard off
  for deployments deliberately crawling their own network.
- `BlockedAddressError`, a `NetworkError`.
- Coverage measurement: `pytest-cov`, gated at 90% in `pyproject.toml`, run by
  `scripts/check.sh`/`check.ps1` and by CI, which publishes `coverage.xml` as
  an artifact even on a failing run.

- **Canonical URL handling.** A page's `<link rel="canonical">` claim is now
  acted on, under one rule that governs the whole feature:

  > A canonical claim may only affect URLs on the host that made it.

  A same-host claim is honoured and enters the crawl as an ordinary discovery
  — normalised, deduplicated, routed, queued — so there is no path from a
  claim to a frontier that skips deduplication. A cross-host claim is refused,
  counted, and published. Comparison is on the host, so an `http` page may
  name its `https` self; there is no public-suffix list, so a subdomain is a
  different host.

  **The rule is a security boundary and is deliberately not configurable.**
  Treating a declared canonical as the deduplication key — the obvious
  implementation — would let any page record an arbitrary URL as seen in a
  cluster-wide Bloom filter that cannot delete, barring that URL from the
  crawl permanently. The threat model is in
  `docs/Architecture.md#canonical-url-handling`.
- New `CanonicalPolicy` port with `SameHostCanonicalPolicy` behind it;
  synchronous and pure, with no cache, clock, or state.
- New `CanonicalVerdict` model and `CanonicalOutcome` enum.
- New `CanonicalHonoured` and `CanonicalRejected` domain events.
- `CRAWLER_CANONICAL_ENABLED` (default `true`). The only setting; disabling it
  removes the feature entirely rather than relaxing the rule.
- Four metrics: `crawler_canonical_honoured_total`,
  `crawler_canonical_placed_total`, `crawler_canonical_rejected_total`,
  `crawler_canonical_self_referential_total`.
- `docs/ARCHITECTURE_OVERVIEW.md`, `docs/FINAL_PROJECT_SUMMARY.md`, and the
  generated `docs/REPOSITORY_STATISTICS.md`.
- `scripts/benchmark_canonical.py`.
- Four `check_docs.py` checks: milestone agreement across the handoff, state
  document, and README; roadmap freshness; generated-statistics verification;
  and a previously silent skip made loud.

### Changed

- `CrawlOutcome` gains `canonical_url`, `canonical_outcome`, and
  `canonical_placed`. `CrawlProgress` gains four canonical counters. Both are
  additive with defaults; existing construction sites are unaffected.
- `FrontierRepository` is now documented as **reserved for future extension
  and intentionally unimplemented**, with the shape of question it answers and
  why durability arrived through the `Frontier` port instead. It remains part
  of the public API and is not removed.
- The redirect/`robots.txt` boundary is documented as a known limitation:
  rules are evaluated once on the dispatched URL, and a host reached by
  redirect is fetched without its own rules being read.
  `CRAWLER_HTTP_MAX_REDIRECTS=0` is the conservative configuration.
- Documentation reconciled with the implementation throughout: a README status
  line two milestones stale, a roadmap listing delivered work as remaining, an
  architecture document describing the frontier as in-memory-only five
  milestones after durability shipped, a handbook documenting directories that
  do not exist, and nine docstrings promising delivered work as future.

### Fixed

- **A canonical claim bypassed `CRAWLER_MAX_DEPTH`.** The limit was applied
  only to a page's links, so a claim was placed unchecked and a chain of pages
  naming one another walked past any configured depth — `max_depth=2` fetched
  thirteen pages. Claims now pass through the same depth check links do.
- **A malformed canonical claim could end a crawl iteration.** A declared URL
  the policy could not judge propagated out of the orchestrator, whose
  contract says it does not raise for ordinary crawl failures. Contained,
  logged, and the page's own links are still placed.
- `test_one_hundred_thousand_dispatches` no longer dominates the suite's wall
  time. The cost was pytest capturing ~300,000 log records that nothing
  asserts on, not the work being measured; `tests/test_politeness.py` runs in
  6 s against roughly 170 s before.
- The `testcontainers.redis` deprecation warning on every test session.

## [1.0.0] — 2026-08-07

First public release. Nineteen milestones of work, released under the MIT
licence with reproducible container builds and a CI pipeline enforcing every
quality gate.

### Added

- **Distributed crawl execution.** Multiple nodes operate as one logical
  crawler. Each derives domain ownership from a consistent hash ring built
  from observed cluster membership; nothing is stored, transferred, or
  coordinated.
- **The crawl pipeline.** URL normalisation, cluster-wide Bloom
  deduplication, ownership resolution, cross-node forwarding, a bounded
  priority frontier with deterministic ageing, per-domain token-bucket
  politeness, HTTP fetching, and HTML parsing — driven in a cycle by
  `CrawlLoop` across a bounded worker pool.
- **Adaptive rate control.** AIMD per domain behind the `RatePolicy` port.
  Each domain converges on the rate its host tolerates.
- **Cluster coordination and recovery.** Heartbeat publication, membership
  observation, failure detection through an explicit state machine, and
  automatic ring rebuilds. A node that goes quiet is suspected, then
  concluded unavailable, and its domains move without a handover protocol.
- **Durable frontier.** `CRAWLER_FRONTIER_DURABLE=true` journals every
  frontier change to SQLite and replays it in arrival order at startup.
  Delivery becomes at-least-once. Off by default.
- **Robots Exclusion Protocol.** `robots.txt` retrieved, parsed, cached per
  node, and obeyed between dispatch and fetch. `Crawl-delay` is enforced in
  the politeness gate alongside `Retry-After` and the token bucket. On by
  default.
- **Domain event dispatch.** An `EventPublisher` port carries events to an
  inline or queued dispatcher with three built-in subscribers: per-type
  counters, a uniform machine-readable log stream, and a bounded flight
  recorder. A subscriber cannot affect the crawl.
- **Retry of failed fetches.** A `RetryPolicy` port decides whether, when,
  and why. The attempt count travels on the queue entry and survives a
  restart; the backoff is enforced by the politeness controller. On by
  default.
- **Operational surface.** Startup validation, `/health`, `/ready`,
  `/metrics` (Prometheus text or JSON), an orderly five-phase shutdown that
  withdraws the node's heartbeat, six CLI commands, and a chaos suite.
- **Container support.** A multi-stage `Dockerfile` producing a non-root
  runtime image with a health check, and a `docker-compose.yml` running
  Redis, one to three crawler nodes, and optionally Prometheus.
- **Continuous integration.** GitHub Actions running Ruff format, Ruff lint,
  MyPy strict, the test suite, a documentation-accuracy check, and a
  container build on every push and pull request.
- **Documentation.** Product requirements, an engineering handbook, an
  architecture document explaining why each decision was made, and
  operational guides: overview, deployment, operations, runbooks, failure
  recovery, and benchmarks.

### Notes

- **This is the first tagged release, not the first working version.** The
  crawler has been functional since milestone 14; 1.0.0 marks the point at
  which the architecture, the configuration surface, and the operational
  contract are considered stable enough to promise compatibility for.
- **Not implemented, deliberately:** canonical URL handling (the value is
  attacker-controlled page content and needs a threat model before it needs
  code), and JavaScript rendering, search indexing, and analytics — all
  documented non-goals.

[Unreleased]: https://github.com/tarun89034/Distributed-Web-Crawler-with-Cluster-Wide-Adaptive-Politeness-Enforcement/compare/v1.1.0...HEAD
[1.1.0]: https://github.com/tarun89034/Distributed-Web-Crawler-with-Cluster-Wide-Adaptive-Politeness-Enforcement/releases/tag/v1.1.0
[1.0.0]: https://github.com/tarun89034/Distributed-Web-Crawler-with-Cluster-Wide-Adaptive-Politeness-Enforcement/releases/tag/v1.0.0
