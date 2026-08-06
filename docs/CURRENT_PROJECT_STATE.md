# Current Project State

Authoritative record of implementation progress. Do not infer progress from
commit history.

## Status

- Architecture: Complete
- Runtime foundation: Complete
- Crawl execution: Complete — the loop runs
- Crawl durability: Complete — queued work survives a restart
- Web standards: Complete — `robots.txt` is obeyed
- Eventing: Complete — published events reach subscribers
- Fault tolerance: Complete — a transient fetch failure is retried
- Handbook: Complete
- Ready for next milestone.

The crawler is functionally complete for its documented scope: a node crawls,
cooperates with peers, recovers from their failures, adapts its rate per
domain, respects the rules hosts publish, retries what fails transiently,
reports on itself — through metrics, health checks, and a subscriber-fed event
stream — and resumes its queue after a restart. What remains is listed under
[Remaining](#remaining), and neither item is machinery the architecture lacks.

## Current Architecture

Five layers, dependencies pointing inward. `core` has zero third-party
imports; every boundary is a `typing.Protocol` in `core.interfaces`.

```
bootstrap/          composition root — the only place objects are wired
  presentation/     CLI (6 commands), ring visualizer
    infrastructure/ adapters: hashing, persistence, scheduling, http,
                    network, messaging, observability
      application/  services orchestrating the domain through ports
        core/       models, value objects, events, exceptions, ports
```

| | Count |
|---|---|
| Ports (`core.interfaces`) | 28 |
| Application services | 13, of which 9 publish events |
| Domain event types | 41 defined — see the breakdown below |
| Configuration settings | 89 `CRAWLER_*` variables |
| Source files | 137 in `src/`, 48 in `tests/`, 18 in `scripts/` |

**The 41 event types are not all in the same state**, and the distinction
matters when reading the stream:

| | Count | Where they go |
|---|---|---|
| Published | 26 | Through the dispatcher to subscribers, and to a log record sharing the event's id |
| Infrastructure-only | 10 | A log record and nothing else — they are constructed inside adapters, and publishing is an application-layer act |
| Never constructed | 5 | Defined in `core.events` and built nowhere |

The infrastructure-only ten are `DispatchAllowed`, `EnvelopeRetried`,
`FetchStarted`, `ParseStarted`, `RateDecreased`, `RateIncreased`,
`RetryAfterApplied`, `RetryAfterRegistered`, `RobotsRetrieved`, and
`TokenConsumed`. Widening the stream to include them needs no new seam — the
same `EventPublisher` port, passed one layer down.

The unconstructed five are `HeartbeatReceived`, `NodeJoined`, `NodeLeft`,
`OwnershipChanged`, and `RateUpdated`. They predate the subsystems that would
have emitted them and were superseded before those subsystems were built:
membership changes are reported as `NodeAppeared`/`NodeDisappeared` against an
observed snapshot rather than as join/leave, ownership movement is reported in
aggregate by `OwnershipRebuilt` because ownership is derived and never
individually assigned, and rate changes are reported by the specific
`RateIncreased`/`RateDecreased`. They are dead definitions, and removing them
is a decision pending rather than an oversight.

Two implementations now exist behind the `Frontier` port — `LocalFrontier`
(in memory) and `DurableFrontier` (journalled) — and the composition root
chooses between them from configuration. Nothing above the port can tell them
apart, which is what makes durability a deployment decision rather than a code
path.

Redis remains a coordination store holding facts that must be shared —
membership, heartbeats, rate state, the seen-URL filter — and never
conclusions that can be derived. Ownership is still computed locally from
membership on every node. The frontier journal is **per node** and is not
shared state.

**Two unrelated things are called `RetryPolicy`**, and the collision is worth
knowing before it is discovered. `core.interfaces.RetryPolicy` decides whether
a failed *fetch* is attempted again; `infrastructure.persistence.RetryPolicy`
bounds the backoff on a failed *Redis command*. The composition root is the
only module that names both, and it aliases the second to `RedisRetryPolicy`
on import so the bare name always means the first.

## Runtime Pipeline

**Crawl execution**, one iteration of `CrawlerService.crawl_once()`:

```
discovered URL ──▶ normalise ──▶ deduplicate ──▶ resolve owner (local ring)
                                                        │
                                      ┌─────────────────┴─────────────────┐
                                    local                              remote
                                      ▼                                  ▼
                              frontier (journalled                 forwarding
                              when durable)                        POST /enqueue
                                      ▼
                          schedule ──▶ politeness gate ──▶ robots ──▶ fetch
                                              ▲               │           ▼
                                              │            denied   rate feedback
                                       retry backoff          │           ▼
                                              │          iteration ends  parse
                                       retry decision ◀── no usable        ▼
                                              │           response   discovered URLs
                                        requeue (attempt+1)              — repeat
```

The robots check sits *after* the scheduler has consumed an entry and *before*
the fetcher is called. That is the only point that is simultaneously outside
the scheduler's suspension-free inspect-to-consume window, on the single path
every URL takes, and on the node that owns the domain.

The retry decision sits on the other side of the fetch, and reaches the
pipeline again in two places: the entry is resubmitted with its attempt count
advanced, and the backoff is registered with the politeness gate the next
dispatch will consult.

`CrawlLoop` (infrastructure) repeats that across a bounded worker pool and
owns every timer and sleep. The application layer owns none.

Each stage above also *publishes* what it did, through the `EventPublisher`
port, to whatever subscribers the composition root registered. That path is
deliberately drawn beside the pipeline rather than in it: nothing in the
diagram waits on a subscriber, reads what one recorded, or behaves differently
because one exists.

**Cluster coordination**, on its own timers and off the crawl path:

```
heartbeat ──▶ membership observation ──▶ snapshot ──▶ diff ──▶ failure detection
                                                                     ▼
                          ownership updated ◀── ring rebuild ◀── recovery decision
```

**Node lifecycle**, in order — outward on the way up, inward on the way down:

```
validate ──▶ probes ──▶ cluster observation ──▶ recover frontier ──▶ seed ──▶ crawl
stop ──▶ quiesce ──▶ drain ──▶ flush ──▶ close
```

Frontier recovery runs *before* seeding, so a restart resumes its queue rather
than putting a fresh seed list in front of it.

## Completed

**M1–M13** — architecture, domain model, configuration, consistent hash ring,
Redis coordination, scheduling, token-bucket politeness, HTTP fetching, HTML
parsing, distributed forwarding, Bloom deduplication, cluster membership,
failure detection, automatic ownership recovery, adaptive rate control (AIMD),
and the operational surface (`/health`, `/ready`, `/metrics`, startup
validation, orderly shutdown, chaos suite).

**M14 — Crawl Loop Orchestration.** The components built by M1–M13 are now
driven in a cycle. `CrawlerService.crawl_once()` runs one iteration —
dispatch, fetch, rate feedback, parse, deduplicate, route, forward — and
returns an immutable `CrawlOutcome`. `CrawlLoop` (infrastructure) repeats it
across a bounded worker pool, waits on the scheduler's own wakeup instant when
idle, and stops in two stages so an orderly shutdown can drain in-flight
fetches. Seeds enter through `CRAWLER_SEED_URLS` or `crawler crawl --seed` and
are routed exactly like discovered links.

`crawler serve` crawls. Before that milestone it coordinated a cluster and
fetched nothing.

**M15 — Durable Frontier & Crash Recovery.** Queued work survives the process
when `CRAWLER_FRONTIER_DURABLE=true`. `DurableFrontier` implements the same
`Frontier` port `LocalFrontier` does and is chosen in its place at the
composition root; it delegates every ordering decision — priority, ageing,
FIFO tie-breaking, capacity — to a `LocalFrontier` it holds, and journals each
change to a SQLite file. Recovery replays the journal in arrival order at
startup, so a restart resumes where it stopped. Reads, including the
`peek_candidates` that runs on every dispatch, touch no storage.

Dispatched-but-unconfirmed URLs are held in a bounded in-flight table and
restored too, which makes delivery **at-least-once**: a crash re-fetches a
bounded number of pages rather than losing them permanently to a
deduplication filter that has already recorded them.

Durability is **off by default**. It costs ~86 µs per enqueue against ~1.6 µs
in memory, which is negligible beside a network fetch and is not negligible in
a test; a node that wants it asks for it.

**M16 — Web Standards Compliance.** The crawler now *obeys* the conventions it
previously only *recorded*. `CachingRobotsPolicy` implements a `RobotsPolicy`
port: it retrieves each origin's `robots.txt` through the existing `Fetcher`,
parses it into the rules addressed to this crawler, holds them in a bounded
per-node LRU with a TTL, and answers one question — *may this URL be fetched?*
— with an immutable `RobotsVerdict`.

`CrawlerService` asks it between dispatch and fetch. `Disallow`, `Allow`,
longest-match precedence, `*`/`$` wildcards, per-agent group selection, and
`Crawl-delay` are all honoured. A `404` restricts nothing; a `5xx` or an
unreachable host withholds the whole host until the entry expires, which is
RFC 9309's guidance and configurable.

A published `Crawl-delay` becomes a brake in `PolitenessController` beside
`Retry-After` and the token bucket. A domain waits for whichever is
**longest** — each is a separate promise, and satisfying one says nothing
about the others.

`<meta name="robots">` is consumed in `_place_discoveries`: `nofollow`
withholds a page's links *before* deduplication is asked. `noindex` is
recorded and acted on nowhere — this crawler maintains no index to exclude a
page from. `<link rel="canonical">` remains recorded and unused.

Enforcement is **on by default**. The parser is untouched: it still records
and still decides nothing, and AST and whole-package guards fail the build if
that stops being true.

**M17 — Eventing & Observability.** The domain events, constructed and logged
since their subsystems were built, now *go* somewhere. An `EventPublisher`
port carries them to an `EventDispatcher` in `infrastructure/messaging`, and
three built-in subscribers observe the stream: `MetricsSubscriber` counts
events by type, `LoggingSubscriber` emits one uniform machine-readable record
per event at DEBUG under `crawler.events.stream`, and `DiagnosticsSubscriber`
is a flight recorder — the most recent 256 events in order, plus cumulative
counts of the failure-shaped ones, for reading *backwards* from a fault.

One iteration of a completed crawl publishes exactly this sequence, and
`test_ordering_within_one_iteration_tells_the_crawl_story` pins it in full:

```
URLDequeued → FetchCompleted → ParseCompleted → URLAccepted → URLDiscovered → URLQueued
```

`URLAccepted` precedes `URLDiscovered` because deduplication is asked about
the whole page's links at once, before the per-link placement loop runs.

Two dispatch strategies behind one port, chosen by configuration exactly as
the frontier and rate policy are: `InlineEventDispatcher` delivers inside
`publish` (the default), and `QueuedEventDispatcher` defers delivery to a
single background drain task over a bounded FIFO queue. Both preserve
publication order exactly; the queue drops the **newest** on overflow and
counts every drop, because an observability queue must never apply
backpressure to the crawl it observes.

A subscriber's exception is counted, logged — loudly once, quietly on repeats
— and goes no further. Nine services publish, each through the port, each
optionally: `CRAWLER_EVENTS_ENABLED=false` hands them `None` and no dispatch
machinery exists at all. Publishing costs 3.3 µs inline with all three
subscribers, 0.29 µs queued.

**M18 — Retry of Failed Fetches.** A fetch that fails transiently is now tried
again. Before this milestone a failed URL was not merely unfetched but *gone*,
because deduplication had already recorded it, so the next page linking to it
would be told the URL had been seen. A momentary DNS failure cost a page
permanently.

A `RetryPolicy` port decides whether, when, and why;
`ExponentialBackoffRetryPolicy` in `infrastructure/scheduling` implements it
with a capped exponential backoff and equal jitter drawn from an injected
`Random`. The policy is **pure** — no clock, no I/O, no state between calls —
so it can be exercised exhaustively without a fixture and has no per-URL table
to leak. `CrawlerService` builds a `FetchFailure`, asks, and carries out the
answer; guards over the executable source fail the build if that file ever
multiplies a delay, compares an attempt budget, or names a status code.

**The attempt count rides on `QueueEntry.attempt`.** A queued entry is the
only thing that survives a restart, so a count held anywhere else would reset
on recovery and let a permanently unreachable host be retried from scratch
forever. It journals for free, is read back with a default of `1` so a journal
written by an older build recovers as first attempts, and is bounded by
construction at one integer per queued URL.

**The wait is the politeness controller's fourth brake**, beside `Retry-After`,
`Crawl-delay`, and the token bucket, and a domain still waits for the longest
of them. Nothing new sleeps or holds a timer. Two consequences are deliberate:
the backoff is a **floor rather than a schedule**, since a retried entry
re-enters at the back of its priority class, and it holds the **whole domain**
rather than the one URL — the same call `Retry-After` already made, on the
grounds that a host that just timed out is evidence about the host. The
backoff is registered *before* the entry is resubmitted, so a peer worker
cannot dispatch the retry in the window between the two calls.

Connection failures are retried, and so are the statuses that mean *not now* —
`408`, `425`, `429`, `500`, `502`, `503`, `504`, configurable. A retryable
status **short-circuits before the parser** and produces `FETCH_FAILED`
carrying its status code; previously a `503` reached the parser and produced
`COMPLETED` with zero links. Not retried: `404`/`403`/`410`, a redirect loop,
an oversized body, a parse failure, a routing failure, a robots denial — in
every case another request would produce the same answer.

Retrying is **on by default**: unlike durability it costs nothing while
nothing is failing, and G-004 is a P0 goal. `CRAWLER_RETRY_ENABLED=false`
removes the machinery entirely and reproduces the pre-milestone behaviour
exactly, `503`s included.

At the default budget a permanently dead host costs **3 requests and 2.5 s of
backoff**; at `max_attempts=10`, 10 requests and 171 s. Finite either way,
which is the property that separates a retry from a retry loop.

## Remaining

Roadmap items not yet implemented. Each has a named seam in the existing
architecture and neither requires a boundary to change.

| Milestone | Lands in | Consequence today |
|---|---|---|
| Canonical URL handling | `application` | `ParseResult.canonical_url` is recorded and unused; what it should mean for deduplication needs its own threat model, since the value is attacker-controlled page content |
| Deployment tooling | — | No container image or manifest |

`FrontierRepository` remains defined in `core.interfaces` with no
implementation and no caller. Durability arrived through the `Frontier` port
instead, since what needed to survive was the dispatch queue rather than a
per-domain index; the port is now redundant and is retained pending a decision
to remove it.

Five event types — `HeartbeatReceived`, `NodeJoined`, `NodeLeft`,
`OwnershipChanged`, `RateUpdated` — are likewise defined and never
constructed. See the breakdown under *Current Architecture* for why each was
superseded. Removing them and `FrontierRepository` is one small piece of
deliberate housekeeping, not four.

## Quality gates

All passing as of M18:

| Gate | Result |
|---|---|
| Ruff Format | 203 files |
| Ruff Lint | Clean |
| MyPy (strict) | 203 files |
| Pytest | **2,018 tests** |
| Benchmarks | 16 scripts, runnable together via `scripts/run_benchmarks.py` |

The gate is `scripts/check.sh`, which runs `ruff format --check src tests
scripts`. Running `ruff format --check .` at the repository root instead also
formats Markdown code blocks under ruff 0.16 and reports `README.md` — not a
regression, and worth knowing before it is mistaken for one.

One pre-existing test-suite pathology, unrelated to any milestone and worth
recording so it is not rediscovered as a regression:
`test_one_hundred_thousand_dispatches` runs in **4.8 s on its own** and takes
**165–210 s inside a full run**, which is most of the suite's wall time. The
work is unchanged either way; the difference is pytest's log capture over the
~300,000 records that test emits. It varies by tens of seconds between runs.

## Non-Negotiable

- Derived ownership
- Hexagonal Architecture
- Layered Architecture
- Composition Root only
- Application services never sleep, loop, or hold a timer
- Persistence stores and restores; it holds no crawl policy
- The parser extracts; it obeys nothing it records
- Robots decides *whether*; politeness decides *when*
- The retry policy decides whether, when, and why; the orchestrator only obeys
- A domain waits for the longest of its constraints, never the shortest
- Events describe; nothing about the crawl depends on who heard
- Application publishes through the port; only the composition root subscribes
