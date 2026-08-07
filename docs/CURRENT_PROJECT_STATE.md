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
- Release readiness: Complete — container, CI, licence, changelog
- Canonical URLs: Complete — a claim is honoured only on the host that made it
- Network egress: Complete — non-public addresses are refused by default
- Handbook: Complete
- **Feature complete at v1.1.0. No implementation milestones remain.**

The crawler is complete for its documented scope: a node crawls, cooperates
with peers, recovers from their failures, adapts its rate per domain, respects
the rules hosts publish — `robots.txt`, `Crawl-delay`, `nofollow`, and now
canonical claims — retries what fails transiently, reports on itself through
metrics, health checks, and a subscriber-fed event stream, and resumes its
queue after a restart.

Every roadmap item is delivered. Future work strengthens what exists rather
than adding capabilities; see [Future direction](#future-direction).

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
| Ports (`core.interfaces`) | 29 |
| Application services | 13, of which 9 publish events |
| Domain event types | 43 defined — see the breakdown below |
| Configuration settings | 90 `CRAWLER_*` variables |
| Source files | 141 in `src/`, 50 in `tests/`, 20 in `scripts/` |

Generated equivalents of these figures, verified against the source by CI,
live in [REPOSITORY_STATISTICS.md](REPOSITORY_STATISTICS.md).

**The 43 event types are not all in the same state**, and the distinction
matters when reading the stream:

| | Count | Where they go |
|---|---|---|
| Published | 28 | Through the dispatcher to subscribers, and to a log record sharing the event's id |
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
`RateIncreased`/`RateDecreased`. They are dead definitions, retained
deliberately rather than by oversight — see [Future direction](#future-direction).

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
                                        requeue (attempt+1)         + canonical claim
                                                                          — repeat
```

A page's canonical claim rejoins the pipeline at its head, as an ordinary
discovery, and only after `CanonicalPolicy` has agreed it names the host that
made it. There is no shorter path: a claim reaches a frontier through
deduplication and routing or not at all.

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

**M19 — Production Readiness.** No new crawler capability; everything around
it. A two-stage `Dockerfile` produces a 211 MB non-root image with a health
check and an exec-form entrypoint, so `docker stop` reaches the Python process
and the documented four-phase shutdown is the one that actually runs.
`docker-compose.yml` brings up Redis and one to three nodes, with Prometheus
behind a profile. GitHub Actions runs every gate on every push, plus a
container build and smoke test. The project is MIT licensed, has a changelog
and a release process, and is version **1.0.0** — declared in one place,
`src/crawler/__init__.py`, which `pyproject.toml` reads.

`scripts/check_docs.py` is a new quality gate: it reads the documented claims
and the repository's facts and fails when they disagree. It found four real
problems on its first run, including a configuration count that had been wrong
since M18 and eight settings documented nowhere.

Verifying the compose stack found a **cold-start defect**: a node started with
seeds against a fresh Redis dropped every seed with `ring is empty`, then
polled an empty frontier forever while reporting itself healthy. Both
schedulers run their first tick immediately, but immediately means "when the
event loop gets round to it", and seeding is the caller's next act.
`start_cluster_observation()` now publishes one heartbeat and runs one
observation, awaited, before starting the loops. That was already the
documented intent of both that method and `_serve`; the code did not await it.

**M20 — Canonical URL Handling & Repository Finalization.** The last crawler
capability, and the one deferred four times because it needed a threat model
before it needed code.

`<link rel="canonical">` is the one input to the crawler that is wholly
attacker-controlled and asks to be believed. The obvious implementation —
treat the declared URL as the deduplication key — hands any page the ability
to record an arbitrary URL as seen; the filter is a cluster-wide Bloom filter
that **cannot delete**, so one tag would bar one URL from the crawl
permanently. That is a denial of crawl achievable by publishing a tag, and it
is why this was built last.

One rule governs the feature, and it is **not configurable**:

> A canonical claim may only affect URLs on the host that made it.

Defensible because a site can already control which of its own URLs are
crawled — through `robots.txt`, `nofollow`, and redirects — so honouring a
same-host claim grants no authority it did not have. Honouring a cross-host
claim would grant authority over someone else's resources to whoever can
publish a tag. `CRAWLER_CANONICAL_ENABLED=false` removes the feature; nothing
keeps it and relaxes the boundary, and a test fails the build if
`CanonicalConfig` grows a second field.

Comparison is on the **host**, not the origin: an `http` page may name its
`https` self, because ownership and politeness both key on the host. No
public-suffix list — `a.example.com` and `example.com` are different hosts,
and a claim across them is refused. Conservative in the direction that costs
coverage rather than safety.

`CanonicalPolicy` is a synchronous, pure port with `SameHostCanonicalPolicy`
behind it in `infrastructure/http`, beside the robots policy. Purity is the
point: with no cache, clock, or state, the security property is checkable by
reading one function, and a guard fails the build if the module grows past
forty statements.

An honoured claim enters the crawl as an **ordinary discovery** — normalised,
deduplicated, routed, queued. There is no canonical pipeline and no path to a
frontier that skips deduplication, which is what makes cycles terminate (`A`
names `B`, `B` names `A`, and the filter ends it), what keeps an honoured
claim from ever forwarding (same host ⇒ same owner), and what keeps the link
counters honest (the claim is placed beside the page's links, not folded into
them). `nofollow` withholds the canonical too — a page that asked for none of
its references to be taken up must not have one taken up.

`CrawlerService` compares no hosts, guarded by an AST check over its
executable source; the parser still only extracts.

**The rest of the milestone was finalization**, and it found more than it
expected. `README.md` still announced milestone 18; `CURRENT_PROJECT_STATE.md`
listed delivered deployment tooling as remaining; `Architecture.md` described
the frontier as in-memory-only five milestones after `DurableFrontier`
shipped, and called `FrontierRepository` the durable store; the handbook
documented `benchmarks/` and `configs/` directories that do not exist and a
nested test layout that was never built; and nine shipped docstrings promised
delivered work as future — one of them wrongly, claiming durability removed a
drop that durability does not touch.

`check_docs.py` gained four checks so those cannot recur: milestone agreement
across the session handoff (when one exists), the state document, and the
README; a roadmap-freshness
check that fails when a "remaining" row names an artefact the repository
already has; a generated `REPOSITORY_STATISTICS.md` verified against the
source; and a loud failure where one check previously skipped silently.

Two test-suite findings, both fixed. `test_one_hundred_thousand_dispatches`
was not slow — pytest's capture of the ~300,000 DEBUG records it emits was.
Disabling logging for that one test cut the module from **~170 s to 6 s** and
took roughly three minutes off every full run. And the `testcontainers.redis`
import that warned on every session now prefers `testcontainers.community.redis`
with a fallback, so the suite runs clean against either version.


**Release review — the blockers a fresh pass found.** Before publication the
repository was reviewed as though for the first time. Five items were raised
and all five are closed; two of them mattered.

**A canonical claim bypassed `CRAWLER_MAX_DEPTH`.** The depth limit was
enforced in one place and applied only to a page's links, so a claim was
placed at `depth + 1` unchecked — and each fetched page's claim was placed
unchecked in turn. A chain of pages naming one another walked as far as it
liked: `max_depth=2` fetched thirteen pages. The operator-facing guarantee
that the setting bounds a crawl was not true, and the site being crawled
decided how far the crawler went. The claim now passes through the *same*
`_within_depth` call the links do — shared code rather than a second check
that could drift — and six tests pin it, including a link-versus-canonical
comparison at three depths.

**Nothing stopped the crawler reaching non-public addresses.** A frontier is
filled from page content, so one published link was enough to aim it at
`169.254.169.254`, at a sibling container, or at its own coordination store.
`docs/PRD.md` SR-004 already scoped the product to publicly accessible
resources; nothing enforced it. An address guard in `infrastructure/http` now
refuses loopback, private, link-local, multicast, unspecified, and
unique-local addresses by default, checking the **resolved** address rather
than the URL text — a guarded resolver for hostnames, covering every redirect
hop, and a literal-address check in the fetcher for the hosts aiohttp resolves
by not resolving. `CRAWLER_HTTP_ALLOW_PRIVATE_ADDRESSES=true` turns it off for
a deployment crawling its own network.

The three smaller items: a malformed canonical claim can no longer end a crawl
iteration (contained, logged, the page's own links still placed); the
redirect/`robots.txt` boundary is now documented as a known limitation with
the conservative configuration named; and coverage is measured, gated at 90%,
and published by CI.

**Published surface.** Development-only documents were removed before
publication: the contributor-guide file that duplicated the handbook's
architectural rules, and the session handoff. Handoffs record what one
milestone did and what the next must not break — useful while work is in
progress, noise for anyone reading a finished project. The load-bearing
invariants and subsystem responsibilities they carried now live in
`ENGINEERING_HANDBOOK.md`, which is where architectural rules belong and
which is published. `check_docs.py` tolerates zero handoffs and still fails
on two.

## Future direction

**No roadmap items remain.** Every capability the PRD scopes is implemented,
and the project is feature complete at v1.1.0.

Two things are deliberately defined and unused, and both are decisions rather
than oversights:

`FrontierRepository` is a port in `core.interfaces` with no implementation and
no caller. It describes a *domain-partitioned* frontier store — "what is
outstanding for this host?" — which is a different shape from the dispatch
queue `Frontier` describes, and durability arrived through the latter because
that is what needed to survive a restart. It is **reserved for future
extension and intentionally unimplemented**: it is part of the public API as
`CHANGELOG.md` defines it, so removing it would be a breaking change for a
symbol that costs nothing to keep, and the question it answers is a real one.

Five event types — `HeartbeatReceived`, `NodeJoined`, `NodeLeft`,
`OwnershipChanged`, `RateUpdated` — are defined and never constructed. See the
breakdown under *Current Architecture* for why each was superseded. They are
retained for the same reason: they are cheap, and removing them buys tidiness
rather than correctness.

Work that would strengthen the project without expanding its scope:

| Direction | What it would improve |
|---|---|
| Larger-scale validation — thousands of domains, days of runtime | Evidence for the scalability claims, which are currently argued from benchmarks of parts rather than measured on a whole |
| Frontier sharding within a node | Throughput on a node owning very many domains, where one priority queue is the shared structure |
| Richer diagnostics — a query surface over the flight recorder | Time to diagnose, which today means reading a log stream |
| Reproducible container builds — digest-pinned bases, `SOURCE_DATE_EPOCH` | Verifiability of a build someone else produced |

Out of scope by design, and listed so the boundary stays visible: search
indexing, ranking, machine learning, JavaScript rendering, browser automation,
and analytics. See `PRD.md` §5.

## Quality gates

All passing as of M20, and enforced by GitHub Actions on every push:

| Gate | Result |
|---|---|
| Ruff Format | 211 files |
| Ruff Lint | Clean |
| MyPy (strict) | 211 files |
| Pytest | **2,143 tests** |
| Documentation | `scripts/check_docs.py` — counts, event categories, configuration coverage, version, milestone agreement, roadmap freshness, generated statistics, links |
| Coverage | **93.4%** statements and branches, gated at 90% |
| Container | builds, runs non-root, loads its configuration |
| Benchmarks | 17 scripts, runnable together via `scripts/run_benchmarks.py` |

The local gate is `scripts/check.sh`, which runs `ruff format --check src
tests scripts`. Running `ruff format --check .` at the repository root instead
also formats Markdown code blocks under ruff 0.16 and reports `README.md` —
not a regression, and worth knowing before it is mistaken for one.

**Benchmarks are deliberately not a CI gate.** Figures from different machines
are not comparable and a shared runner is a different machine every run; a
threshold there would fail builds for reasons unrelated to the commit. The
workflow runs weekly and on request to catch a benchmark that has stopped
running at all.

**The suite's long-standing wall-time pathology is fixed.**
`test_one_hundred_thousand_dispatches` took 165–210 s inside a full run
against 4.8 s on its own, and it was recorded here for two milestones as
something to be aware of. It was never the scheduling work: pytest was
capturing the ~300,000 DEBUG records the test emits. Nothing in it asserts on
a log record, so the capture bought nothing. It now disables logging for its
duration — restored in a `finally`, so a failure cannot silence the rest of
the session — and `tests/test_politeness.py` runs in **6 s**, against roughly
170 s before.

The suite still behaves differently depending on whether a Docker daemon is
running: `tests/redis_support.py` selects a backend in descending order of
fidelity — external server, testcontainer, then `fakeredis` — and CI pins the
high-fidelity path. If a test passes locally and fails in CI, check that
first; pytest's header prints which backend was selected.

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
- A canonical claim may only affect URLs on the host that made it — a security
  boundary, and not configurable
- A canonical claim obeys the depth limit through the same call links use
- Non-public addresses are refused on the resolved address, not the URL text
- A domain waits for the longest of its constraints, never the shortest
- Events describe; nothing about the crawl depends on who heard
- Application publishes through the port; only the composition root subscribes
