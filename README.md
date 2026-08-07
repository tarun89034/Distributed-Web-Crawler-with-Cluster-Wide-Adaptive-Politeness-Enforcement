# Distributed Web Crawler

A horizontally scalable web crawler coordinated through Redis, consistent
hashing, and per-domain rate limiting.

**Status: v1.1.0 — feature complete.** A discovered URL is normalised, checked
against a cluster-wide seen-URL filter, routed to its owning node (and
delivered there if that node is not this one), queued in a bounded local
frontier, ordered by priority with deterministic ageing, gated by a per-domain
token bucket, checked against the host's `robots.txt`, fetched over HTTP, and
parsed into more discovered URLs — a loop that terminates, because repeats are
recognised once for the whole cluster. Nodes publish heartbeats, observe each
other, and act on what they see: a node that goes quiet is suspected, then
concluded unavailable, and the ring is rebuilt without it so its domains move
to the nodes that remain. Each domain finds its own crawl rate by AIMD, and
the scheduler is unaware any of it is happening.

The final milestone added **canonical URL handling**, and the interesting part
of it is what it refuses to do. `<link rel="canonical">` is attacker-controlled
page content, so one rule governs the whole feature and is not configurable:

> A canonical claim may only affect URLs on the host that made it.

A same-host claim is honoured and enters the pipeline as an ordinary
discovery — normalise, deduplicate, resolve owner, route — so it can never
reach the frontier by a side channel. A cross-host claim is rejected and
recorded. The decision lives behind a `CanonicalPolicy` port; the parser
still only *extracts* the tag, and `CrawlerService` never compares a host
itself. See [Canonical URL handling](docs/Architecture.md#canonical-url-handling)
for the threat model.

Before it, **retry**: a fetch that fails for a reason that might pass — a reset
connection, a timeout, a `503` — is attempted again, up to a budget, after a
jittered backoff, with the attempt count riding on the queue entry so it
survives a restart. Before that, **eventing**: an `EventPublisher` port
carries domain events to a dispatcher — inline or over a bounded queue — and
three subscribers observe the stream. Before that, **web standards**:
`robots.txt` retrieved, parsed, cached, and obeyed, with `Crawl-delay` as a
third brake in the politeness gate. Before that, a **durable frontier**: with
`CRAWLER_FRONTIER_DURABLE=true` every change is journalled to SQLite and a
restart replays it in arrival order. Before that, the **crawl loop** itself,
and before that the node's **operational surface** — startup validation,
`/health`, `/ready`, `/metrics`, orderly shutdown, and a chaos suite.

## The pipeline

```
URL discovered → normalise → seen before?  ── yes ─→ dropped
                                    │
                                    no
                                    ↓
                             resolve owner (local ring)
                                    ↓
                        ┌───────────┴───────────┐
                     local                   remote
                        ↓                       ↓
                 LocalFrontier          ForwardingEnvelope
                        ↓                       ↓
        inspect → decide → consume      ForwardingTransport
                        ↓                       ↓
            dispatch → FetchContext      POST /enqueue on the owner
                        ↓                       ↓
                     Fetcher              that node's LocalFrontier
                        ↓
                 FetchResult (raw bytes)
                        ↓
                     Parser → ParseResult
                        ↓
              discovered URLs (back to routing — the loop closes)
```

## Deduplication

Every discovered link passes through `DeduplicationService` before it can be
routed, so a cycle of pages linking to each other is broken at the first
repeat. The service answers one question — *has this URL been discovered?* —
and nothing about scheduling, ownership, or depth.

The answer is a `DeduplicationResult`, not a `bool`, because `already_seen` is
a *probabilistic* claim and a bare boolean strips away everything needed to
judge it: the `fingerprint` it was decided under, the `decision_timestamp`,
and the `estimated_false_positive_rate` that says how far it can be trusted.
Confidence is asymmetric and the model records that — a `False` carries a rate
of exactly `0.0`, because a negative answer *proves* the URL was never
recorded, while a `True` carries whatever the filter's current fill implies
(or `None` when no fill has been observed, since reading it scans the whole
array and is never done per URL).

The seen set is a Bloom filter in one shared Redis bit array, so a URL
recorded by any node is known to all of them. At a 0.1% error rate that is
**17 MiB for ten million URLs** — measured at 9.6 bits per URL, **72×
smaller** than holding the URL strings.

The price is that the filter is probabilistic, and the direction matters:

| | Possible? | Consequence |
|---|---|---|
| **False positive** — new URL reported as seen | Yes, at the configured rate | One page not crawled |
| **False negative** — seen URL reported as new | **Never** | — |

Bits are only set, never cleared, so the uncertainty falls entirely on the
harmless side. A crawler that occasionally skips a page is slightly less
complete; one that re-queues fetched pages does not finish.

**The operation is atomic, and the unsafe version is unreachable.** The port
offers `check_and_add(url) -> already_seen` and deliberately no `contains`
and no `add` — a read followed by a write would let two nodes both observe
"not seen" and both crawl, which is the *expected* interleaving under crawler
load, not a rare one. The *k* `GETBIT`s and *k* `SETBIT`s run in one
`MULTI`/`EXEC`, so concurrent callers see exactly one acceptance between them.

Sizing is the standard optimum, computed at construction and documented in
`bloom_filter.py`:

```
m = ceil( -n * ln(p) / (ln 2)^2 )      bit array size
k = round( (m / n) * ln 2 )            hash count
```

`BloomSnapshot` reports estimated insertions, fill ratio, and the error rate
actually being achieved — all inferred from the bits rather than from a
counter that could drift from them. Once that rate passes the configured
target the filter logs a warning, because a saturated filter never errors; it
silently starts discarding real URLs.

URLs enter the filter as a `URLFingerprint` — a value object, like `NodeID`
and `EnvelopeID`. The digest is a wire format (changing it invalidates every
recorded bit cluster-wide), so confining it to one type means swapping
MurmurHash3 or xxHash in later is one class and one set of tests. It is
deliberately *not* the ring's `HashFunction`: both hash, but they invalidate
different state, and swapping the ring's digest must not silently reset the
seen-URL filter.

**The parser never touches the filter.** It returns every link it finds,
duplicates included; collapsing them is a fact about the crawl, not about the
document. Wiring the two would put a Redis round trip inside CPU-bound parsing
and make both untestable apart.

**This is not the same as transport idempotency.** Envelope ids stop a
*retried delivery* being enqueued twice — exact, per-node, seconds. The Bloom
filter stops a *page* being crawled twice — probabilistic, cluster-wide,
permanent. Two independent discoveries of one URL are two envelopes with two
ids, and the transport admits both; only the filter recognises them as one
page.

## Cluster observation

Each node publishes a heartbeat on a timer; each node periodically reads
every heartbeat and freezes what it saw into an immutable
`MembershipSnapshot`. Comparing one snapshot with the next yields
`NodeAppeared` and `NodeDisappeared`.

**`NodeDisappeared` means "missing from the latest observation". It does not
mean "failed".** A node leaves an observation when it shuts down cleanly, when
it is mid-redeploy, when it was briefly slow enough for its heartbeat TTL to
lapse — or when the *observer's* read to Redis came back short. Only some of
those are failures, and an observation cannot tell which it is looking at.

So this layer is careful to stay factual: the event logs at INFO rather than
WARNING (a clean shutdown produces it), the record carries an explicit
`interpretation` field saying it is not a verdict, and a failed read leaves
the previous snapshot in place rather than reporting the whole cluster as
having vanished at once.

Observation is separated from detection because detection is *policy* — how
long an absence must last, how many observations must agree, what happens to
the missing node's domains. Policy is the part that gets tuned; keeping it
above a stable observation layer means it can be replaced without touching
how the cluster is read. It also means observation is safe enough to run from
day one: nothing here can take a node out of service.

Snapshots are immutable because they exist to be compared. A mutable view
that refreshed itself would make "what changed since last time?"
unanswerable — the previous state would quietly become the current one.

Scheduling lives in infrastructure. `HeartbeatPublisher` publishes once and
returns; `MembershipMonitor` observes once and returns; neither owns a timer,
a loop, or a sleep, and the tests assert that against the AST.
`HeartbeatScheduler` owns all of it, runs on a background task so publication
never blocks crawling, corrects for drift, realigns rather than firing a
backlog after a stall, and keeps going when a tick fails — a node that stopped
announcing itself after one store hiccup would look exactly like one that had
failed. Every clock and every sleep is injected, so **there are no timing
assertions in these tests, because there is no timing**.

A heartbeat carries the node's id, timestamp, its own `NodeStatus`, and its
release version. In practice the status is always `ACTIVE`: a node cannot
honestly report itself `SUSPECTED` or `DEAD`, since both are conclusions an
observer reaches about a node that has gone quiet. No new Redis schema — same
key, same TTL, two more optional fields in the existing payload.

## Cooperating nodes

`RoutingService` decides *that* a URL belongs elsewhere; the networking layer
decides *how* it gets there. Routing still opens no connection — it returns
an envelope, and a separate call delivers it — so ordering and ownership stay
testable without a socket.

The envelope carries the whole `QueueEntry`, not just its URL. Depth,
priority, discovery time, and parent all survive the hop; sending only a URL
would make every cross-node forward re-enter the cluster as a fresh seed and
defeat `max_depth` entirely.

**Ownership is never recomputed on arrival.** The receiver checks only that
the envelope names it — a misdelivery guard, answered with a permanent `409`.
Recomputing would give the cluster two authorities on one question, and during
a membership change they would disagree and bounce work between nodes.

Every outcome is a status the sender's retry policy can act on without
parsing a message:

| Status | Meaning | Sender |
|---|---|---|
| `202` | Queued, or already queued | Done |
| `400` / `404` / `409` | Malformed, no endpoint, wrong node | Permanent failure, never retried |
| `413` | Over the body cap | Permanent failure |
| `503` | Frontier full | Retried with backoff |

`503` is backpressure, not failure: the envelope waits in the sender's memory
rather than being dropped by a receiver that could not hold it.

**Transport idempotency is not crawl deduplication.** A timeout cannot
distinguish "never arrived" from "arrived, acknowledgement lost", so a retry
re-sends the *same* envelope — same `EnvelopeID` — and the receiver keeps a
bounded LRU of ids it has already admitted. That covers the sender's retry
budget, which is seconds, so 10,000 ids is ample regardless of crawl size.
Two independent discoveries of one URL are two envelopes with two ids and
*both* are admitted; collapsing those is the Bloom filter's job, at its own
layer. A Bloom filter's false positives are harmless for a seen URL and would
silently destroy a distinct piece of forwarded work.

No `aiohttp` exception and no HTTP status escapes `infrastructure/network` —
the same rule the Redis and fetching layers follow. Retrying is decided by
exception type (`ForwardingUnavailableError`) rather than a status predicate a
caller could forget to consult, and the backoff is the existing Redis-command
`RetryPolicy`, imported rather than restated. (Distinct from the fetch
`RetryPolicy` port added later — same name, unrelated jobs.)

The parser answers the encoding question the fetcher deliberately left open
— `Content-Type` charset, then `<meta charset>`, then a BOM, then UTF-8 —
and never passes over a decoding failure silently. It extracts links,
resolves them against the document (honouring `<base href>`), and normalises
them through the *same* `normalize_url` the router uses, so one page reached
two ways cannot produce two identities and get crawled twice.

It records `<link rel="canonical">` and `<meta name="robots">` without
obeying either: acting on them is a crawl decision needing context the parser
does not have. `CrawlerService`, one layer up, is where `nofollow` withholds
a page's links; `noindex` is recorded and acted on nowhere, because this
crawler maintains no index to exclude a page from.

`robots.txt` is retrieved once per origin per hour, held in a bounded
per-node cache, and consulted between dispatch and fetch — the one point
every URL passes through, on the node that owns the domain, and outside the
scheduler's inspect-to-consume window. A `Crawl-delay` becomes a third brake
in the politeness gate beside `Retry-After` and the token bucket, and a
domain waits for whichever is longest. A `404` restricts nothing; a `5xx` or
an unreachable host withholds the whole host until the entry expires.
Enforcement is on by default.

Forty-one domain events are defined and **twenty-six are published** through
one port by nine services, carried to subscribers by a dispatcher in
infrastructure — inline by default, or over a bounded queue drained by a
background task. The rest are constructed inside adapters and reach a log
record only, because publishing is an application-layer act. Three subscribers
ship built in: one counts events by type, one emits a uniform machine-readable
stream, one is a flight recorder holding the last 256 events for reading
backwards from a fault. A subscriber's exception is counted, logged, and
contained; the publish port is synchronous so that no publish site can open a
suspension point where there must not be one. Events describe what happened,
and nothing about what happens next depends on who heard.

A fetch that fails transiently is **tried again**. A `RetryPolicy` port decides
whether, when, and why; the crawl orchestrator asks and obeys, and computes no
part of the answer. The attempt count rides on the queue entry, so it is
journalled with the entry and survives a restart rather than resetting to
zero. The wait is registered with the politeness controller as a fourth reason
a domain is held back, beside `Retry-After`, `Crawl-delay`, and the token
bucket — a domain still waits for the longest of them. Connection failures and
the statuses that mean *not now* — `408`, `425`, `429`, `500`, `502`, `503`,
`504` — are retried; a `404`, a redirect loop, an oversized body, and a parse
failure are not, because asking again produces the same answer.

The fetcher takes a `FetchContext` — the work item plus this attempt's
`request_id`, `attempt_number`, and timings — rather than a bare queue entry.
A context outlives an attempt that returns nothing, which is when its
metadata matters most, and later concerns extend the context instead of
growing the `fetch()` signature.

Dispatch inspects a window of `DispatchCandidate`s without consuming any,
asks the politeness gate which may proceed, and only then removes that one.
A denied URL **stays queued** — never dropped, never requeued out of order —
so the scheduler simply dispatches a different domain instead of blocking.

Politeness is a per-domain token bucket: tokens accrue continuously at the
configured rate up to a burst capacity, and refill is computed lazily from
elapsed time, so there is no timer and no polling. An explicit `Retry-After`
deadline denies dispatch regardless of available tokens. `next_wakeup()`
computes when the next domain becomes eligible — it never sleeps.

Fairness is a deterministic round-robin: among eligible candidates in the
window, the domain that dispatched least recently wins. Priority selects the
window; fairness selects within it.

*How fast* a domain may be crawled is separated from *how that rate is
enforced*: a `RatePolicy` supplies the rate and the token bucket enforces it.
The only implementation is `ConstantRatePolicy`, returning the configured
RPS for every domain; adaptive control replaces that one class without the
controller, gate, or scheduler changing.

Low-priority URLs cannot starve. The frontier ages waiting entries
deterministically — `effective = max(HIGH, base - waited_cycles //
aging_interval)` — so a `LOW` URL is promoted a level every
`CRAWLER_FRONTIER_AGING_INTERVAL` dispatches and, once it reaches `HIGH`,
beats every URL queued after it. No randomness, no weighting; the wait is
bounded by roughly two ageing intervals. Selection stays O(1) in queue
depth.

## What Redis does and does not do

Redis is a coordination store, not a decision-maker. It holds three keys:

| Key | Holds |
|---|---|
| `ring:nodes` | **Physical** node membership — node identifiers, nothing else |
| `heartbeat:{node_id}` | Latest liveness signal, with a configurable TTL |
| `domain_rate:{domain}` | Per-domain token-bucket state |

It stores **facts that must be shared** and never **conclusions that can be
derived**. Who is in the cluster is a fact; who owns `example.com` is a
conclusion, computed locally from that membership by the hash ring. So
`owner_for()` performs no Redis call at all — resolution is ~2 µs of local
arithmetic on the hot path, and it keeps working through a Redis outage.

Concretely, Redis never stores a `RingSnapshot`, virtual nodes, or
domain-to-node assignments. Each node rebuilds an identical ring locally
from three inputs:

| Input | Source |
|---|---|
| Physical node IDs | Redis (`ring:nodes`) |
| Virtual-node count | Local config (`CRAWLER_HASH_RING_VIRTUAL_NODES`) |
| Hash function | Code (`Sha256HashFunction`) |

For a 6-node cluster that means Redis holds 6 short strings while each node
derives 768 virtual nodes locally. This separation is mandatory and is
enforced by `tests/test_membership_invariant.py`, including a static guard
that fails if derived ring state is ever referenced in the persistence
layer.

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

- Python 3.13+ and [uv](https://docs.astral.sh/uv/) — to run from source
- Docker and Docker Compose — to run the container, instead of the above

## Quickstart

**With Docker**, which needs nothing else installed and brings its own Redis:

```sh
docker compose up --build                       # Redis and one crawler node
curl localhost:9101/health                      # the node's own verdict on itself
curl localhost:9101/metrics | grep pages_fetched
```

Give it a seed of your own with `CRAWLER_SEED_URLS=https://example.org/ docker
compose up --build`, and stop it with `docker compose down -v`. `docker compose
--profile cluster up --build` runs three nodes instead of one — see
[Running a cluster](#running-a-cluster).

**From source:**

```sh
uv sync                          # create .venv and install dev tooling
uv run crawler validate          # effective configuration + every startup check
uv run pytest                    # run the test suite
```

Running from source with no Redis reachable is *expected* to report a degraded
node rather than a broken one: ownership is computed locally, so a crawler
without its coordination store keeps crawling what it owns. Start one with
`docker run -p 6379:6379 redis:7.4-alpine` if you want the full picture.

## Running a cluster

```sh
CRAWLER_SEED_URLS=https://example.com/ docker compose --profile cluster up --build
```

Three nodes and one Redis. Every node is given the *same* seed list, and
exactly one of them crawls each seed — the one the ring says owns its domain.
The other two forward their copy and drop it if the owner is not up yet, which
is why the interesting thing to watch is that `pages_fetched_total` is
non-zero on exactly one node:

```sh
for p in 9101 9102 9103; do curl -s localhost:$p/metrics | grep '^crawler_pages_fetched_total'; done
```

Then stop that node and watch its domains move without any handover protocol:

```sh
docker compose stop crawler-3
```

Add `--profile metrics` for a Prometheus at `localhost:9090` already pointed
at all three.

## Running a node

```sh
uv run crawler validate          # is this node fit to start?      exit 1 if not
uv run crawler serve             # run until SIGTERM, then stop in order
uv run crawler crawl --seed URL  # the same, starting from a URL you name
uv run crawler status            # health, readiness, and metrics, once
uv run crawler ring              # this node's view of the keyspace
uv run crawler check-config      # does the configuration load?
```

A running node serves `/health`, `/ready`, and `/metrics` on port 9100.
`/metrics` is Prometheus text by default, JSON with `?format=json`.

`crawl` is `serve` with seeds appended and deliberately nothing more — one
startup path, so the command used in an incident is the one that has been
exercised. Seeds may equally come from `CRAWLER_SEED_URLS`, and both end up
in the same place by the same route.

## The crawl loop

`CrawlerService.crawl_once()` is one iteration: take the next URL the
scheduler releases, fetch it, tell the rate controller what the response
implies, parse it, ask deduplication which of the discovered links are new,
and route each of those to its owner. It returns a `CrawlOutcome` — a record,
not a status code, because an iteration ends in six distinguishable ways and a
caller that has to infer which from a bare boolean re-derives it from whatever
fields happen to be set.

It does not loop, sleep, or hold a timer. `CrawlLoop`, in infrastructure,
owns all three — the same split `HeartbeatPublisher` and `HeartbeatScheduler`
make, and for the same reason: business logic that sleeps can only be tested
by waiting, and none of the 73 tests covering this milestone waits for
anything.

Concurrency is the size of the worker pool and nothing else. There is no
semaphore alongside it, because it would guard exactly the invariant the pool
size already guarantees, and two mechanisms enforcing one limit is how they
come to disagree.

**A failure in one stage never reaches another:**

| What fails | What happens |
|---|---|
| Fetch | Rate controller told, outcome returned, loop continues. The URL is **not** requeued — retry is a policy with a budget, and an unbounded one turns a single unreachable host into a loop that never advances |
| Parse | Outcome returned; the rate controller is **not** told. The server served the request perfectly well, and reporting a decoding bug as congestion would throttle a healthy site for the crawler's own fault |
| Deduplication | The page still counts as crawled; only its links are lost. A store blip must not look like a site that stopped responding |
| One link | Contained per link, not per page. A full frontier, an unroutable domain, or a peer with no address costs that one link and not the other forty-nine |

Seeds are **recorded** in the seen-URL filter and **not filtered by** it. Not
filtered, because a seed is an operator instruction and dropping one because
an earlier run recorded it would make a restarted crawl silently do nothing.
Recorded, because the seed is a page like any other and the site links back to
it — leaving it unrecorded makes it the one URL nothing recognises, so the
first page linking home queues it a second time.

The depth limit is applied **before** deduplication. Recording a URL as seen
and then discarding it for depth would bar it permanently, so the same page
found later by a shorter path — the normal case, since the web is not a tree —
would come back "already seen" and never be crawled.

## A frontier that survives

Set `CRAWLER_FRONTIER_DURABLE=true` and queued work outlives the process.

The design is one line: **ordering lives in memory, durability lives on disk,
and neither reimplements the other.** `DurableFrontier` implements the same
port `LocalFrontier` does, holds a `LocalFrontier` for every ordering decision
— priority, ageing, FIFO tie-breaking, capacity — and separately journals each
mutation to SQLite. A priority queue implemented in SQL was rejected outright:
it would put the ageing formula in two places, one in Python and one in an
`ORDER BY`, and the first change to either would make a restarted crawler
dispatch in a different order than a running one.

**Reads cost nothing.** `peek`, `peek_candidates`, `size`, and `snapshot`
never touch the journal — measured at 87.9 µs against 89.8 µs for a 32-wide
dispatch window over 10,000 queued URLs, a 2% difference that is noise. Only
the three operations that change what is queued write anything.

**Writes go to disk first, then to memory**, and compensate if memory refuses.
That direction is chosen deliberately: a journal briefly ahead of memory can at
worst restore a URL that was never queued, costing one fetch, while a journal
briefly behind loses one that was — and deduplication guarantees nothing will
ever reintroduce it. One failure is invisible; the other is permanent.

**A dispatched URL is not simply deleted.** `take` moves it from `pending` to
`in_flight` in one transaction, so no crash can see it in both or neither. On
restart everything in `in_flight` returns to `pending`, because a process that
has just started owns nothing that was in flight. Nothing acknowledges
completion — the crawl loop has no such call, and adding one would be
orchestration leaking into storage — so the table is bounded to the most
recent `CRAWLER_FRONTIER_IN_FLIGHT_RETENTION` rows instead. A crash therefore
restores every genuinely in-flight URL plus some already-crawled ones, which
are fetched again. That is at-least-once, and for a crawler it is the right
trade.

| Level | Survives | Cost per enqueue |
|---|---|---|
| `CRAWLER_FRONTIER_DURABLE=false` (default) | nothing | 1.6 µs |
| `synchronous=normal` (default when durable) | process kill, OS crash | 86 µs |
| `synchronous=full` | power loss | 479 µs |

Durability is off by default because 86 µs against 1.6 µs is invisible beside a
network fetch and very visible in a test suite. Recovery runs at ~10 µs per
URL — a 100,000-URL frontier is back in under a second — and the journal costs
about 240 bytes per queued URL.

## Documentation

Start here:

| | |
|---|---|
| [Overview](docs/Overview.md) | What there is, and how it fits together |
| [Architecture overview](docs/ARCHITECTURE_OVERVIEW.md) | The diagrams — layers, pipeline, ownership, events, recovery |
| [Final project summary](docs/FINAL_PROJECT_SUMMARY.md) | The project in one document, including what was learned |

Operating it:

| | |
|---|---|
| [Deployment](docs/Deployment.md) | Getting a cluster running |
| [Operations](docs/Operations.md) | Metrics, alerts, and routine work |
| [Runbooks](docs/Runbooks.md) | One section per fault |
| [Failure recovery](docs/FailureRecovery.md) | What happens when a node dies |
| [Benchmarks](docs/Benchmarks.md) | What is measured, and how to read it |
| [Release](docs/Release.md) | Release checklist and versioning policy |

Understanding and extending it:

| | |
|---|---|
| [Architecture](docs/Architecture.md) | Why each subsystem is built the way it is |
| [Engineering handbook](docs/ENGINEERING_HANDBOOK.md) | The architectural constitution and its rationale |
| [Product requirements](docs/PRD.md) | What the product is for, and what it is not |
| [Current project state](docs/CURRENT_PROJECT_STATE.md) | The authoritative implementation status |
| [Repository statistics](docs/REPOSITORY_STATISTICS.md) | Generated from the source, verified by CI |
| [Changelog](CHANGELOG.md) | What changed, and when |
| [CLAUDE.md](CLAUDE.md) | The contributor guide — read before changing anything |

Run every quality gate at once — format, lint, types, tests with coverage,
and the documentation check, in the order CI runs them:

```sh
./scripts/check.sh               # POSIX
./scripts/check.ps1              # Windows
```

### Coverage

Coverage is a gate, not a statistic: `pytest --cov` fails below the threshold
in `pyproject.toml`. It is **not** enabled by default, because measuring it
costs about a third of the suite's runtime and the runtime is what makes the
suite something you run before every commit.

```sh
uv run pytest --cov                        # terminal summary, applies the gate
uv run pytest --cov --cov-report=html      # htmlcov/index.html, line by line
uv run pytest --cov=crawler.core.models    # one package, while working on it
```

CI publishes `coverage.xml` as an artifact on every run, including a failing
one — the run that failed the gate is the one whose report someone needs.

Run every benchmark and write one consolidated report:

```sh
uv run python scripts/run_benchmarks.py
```

Benchmark the hash ring (10k domains across 3/6/12 nodes):

```sh
uv run python scripts/benchmark_hashring.py
```

Benchmark Redis coordination latency (heartbeat write/read, ring load):

```sh
CRAWLER_REDIS_HOST=localhost uv run python scripts/benchmark_redis.py
```

Benchmark the local frontier (100k entries, enqueue/dequeue/priority):

```sh
uv run python scripts/benchmark_frontier.py
```

Benchmark the politeness engine (1k and 10k domains):

```sh
uv run python scripts/benchmark_politeness.py
```

Benchmark the fetcher (starts its own local server):

```sh
uv run python scripts/benchmark_fetcher.py
```

Benchmark the parser (100 and 1000 pages, 50 links each):

```sh
uv run python scripts/benchmark_parser.py
```

Benchmark forwarding (starts two nodes; 1,000 and 10,000 envelopes):

```sh
uv run python scripts/benchmark_forwarding.py
```

Benchmark deduplication (1,000,000 URLs; adds a Redis section if one is up):

```sh
uv run python scripts/benchmark_bloom.py
CRAWLER_REDIS_HOST=localhost uv run python scripts/benchmark_bloom.py
```

Benchmark cluster observation (100 and 1,000 nodes):

```sh
uv run python scripts/benchmark_membership.py
CRAWLER_REDIS_HOST=localhost uv run python scripts/benchmark_membership.py
```

Measured with the store excluded: publishing costs 4.9 µs (~204,000/s) and is
flat in cluster size — one write per node however many peers exist. Observing
is linear: a full observation takes 0.10 ms at 100 nodes and 0.90 ms at
1,000, so a 1,000-node cluster observed every ten seconds spends under a
tenth of a percent of one core on knowing who is there.

Benchmark the crawl loop (orchestration cost, with the network taken out):

```sh
uv run python scripts/benchmark_crawl_loop.py
```

What this measures is the overhead the loop adds on top of work already
benchmarked elsewhere, so the fetcher and parser are instant and every number
is orchestration. One full iteration over a 10-link page costs **240 µs**, and
a whole site crawled from a seed to an empty frontier runs at **~1,280 pages/s
and ~12,800 links/s**, flat from 200 pages to 2,000 — the per-page cost does
not grow as the crawl does. Per-link cost is 24 µs at 10 links and 17 µs at
50; at 200 links a page it rises to 48 µs, where the frontier's ordering
starts to dominate. Running the same crawl through the real loop at 1, 4, and
16 workers costs 1,230, 1,096, and 1,210 pages/s respectively: with no I/O to
overlap, extra workers cannot help, and the point is that they do not hurt.

Benchmark what durability costs the frontier:

```sh
uv run python scripts/benchmark_durable_frontier.py
```

Enqueue goes from 1.6 µs to 86 µs journalled at `synchronous=normal` and
479 µs at `full`; dequeue costs 166 µs, since a dispatch is three statements
where an enqueue is one. The read path is untouched — 87.9 µs against 89.8 µs
for a 32-candidate window over 10,000 queued URLs — which is the number that
says durability stayed off the dispatch path. Recovery runs at ~10 µs per URL
(1,000 URLs in 10 ms, 100,000 in 0.96 s) and the journal costs ~240 bytes per
queued URL.

Against a real crawl those figures are small: a page yielding ten links pays
about 1 ms of journalling beside a fetch measured in tens of milliseconds.
Against an instant fetcher they are not, which is why durability is opt-in.

Benchmark failure detection and ownership recovery (100 and 1,000 nodes):

```sh
uv run python scripts/benchmark_recovery.py
```

No store: recovery deliberately takes no round trip. A full observe → detect
→ rebuild cycle costs 0.54 ms at 100 nodes and 5.15 ms at 1,000 in the steady
state, which is what a healthy cluster pays on every observation forever. The
cycle that actually evicts a node costs 4.6 ms and 109 ms respectively,
once per failure. Removing one node moves 0.91% of domains at 100 nodes and
0.10% at 1,000 — against an ideal `1/N` of 1.00% and 0.10% — and moves them
only onto surviving nodes.

Benchmark adaptive rate control against simulated sites of known capacity:

```sh
uv run python scripts/benchmark_adaptive_rate.py
```

The interesting numbers here are not microseconds. Against a site that serves
0.5 rps, an adaptive crawler gets 94% of its requests served while a
fixed-rate crawler at the default 1.0 rps gets **none** — every request is
refused. Against a 6 rps site, adaptation sustains 4.8 rps where the fixed
crawler manages 1.0. Refusals fall 93–98% compared with a fixed rate, and
mean latency falls 87–91%, because an overloaded server is a slow one.
Convergence takes 2 responses coming down from four times a site's capacity
and 85 climbing up from a tenth of it — the asymmetry doing what it is for.
The control loop itself costs 0.46 µs per observation and 0.12 µs per rate
lookup on the hot path.

Measured on one million URLs sized for one million at 1%: fingerprint 1.05 µs,
bit placement 1.45 µs, insert 7.6 µs (~131,000/s), lookup 4.0 µs
(~253,000/s), 1.14 MiB total. The estimator reported 999,953 insertions
against 1,000,000 actual, and the measured false-positive rate was 0.00956
against a 0.01 target.

Measured between two nodes on loopback: encode 6.9 µs, decode 10.9 µs, ~299
bytes per envelope; 1,000 sequential at 0.38 ms each; 10,000 concurrent at
~3,600 envelopes/s. Throughput is flat from 1,000 to 10,000, and a recognised
duplicate costs the same as a first delivery while skipping the frontier
entirely.

Measured: 3.2 ms per page, ~300 pages/s, ~15,500 links/s, flat from 100 to
1,000 pages.

Measured against a local server: warm fetch 0.54 ms, 1,000 sequential
fetches at 2,700 req/s, 100 concurrent in 64 ms. Connection pooling is worth
**2.9×** even on loopback, where there is no network latency to hide a
handshake.

Measured: eligibility check 0.7 µs, token consume 5.6 µs, full dispatch
decision over a 32-candidate window 48 µs — flat from 1,000 to 10,000
domains, since cost scales with the window, not the domain count.

Measured on 100,000 entries: enqueue 2.7 µs, dequeue 1.7 µs, dequeue under
mixed priorities 2.8 µs, snapshot 8 µs at full depth.

## Testing against Redis

Repository tests run against a real Redis implementation, never a mock. The
backend is selected automatically, in descending order of fidelity, and
printed in the pytest header:

1. `CRAWLER_TEST_REDIS_URL` — an already-running server, used as given.
2. **Testcontainers** — a throwaway `redis:7-alpine`, when a Docker daemon is
   reachable.
3. **fakeredis** — an in-process implementation of the Redis command set,
   including expiry, for machines with neither.

The same test bodies run against whichever is selected, so TTL expiry,
`SCAN` paging, and transaction semantics are exercised either way. Point the
suite at a real server to be certain:

```sh
CRAWLER_TEST_REDIS_URL=redis://localhost:6379/0 uv run pytest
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
| `CRAWLER_SEED_URLS` | *(empty)* | Comma-separated URLs the crawl starts from. Safe to set identically on every node: each seed is routed to its owner, so the cluster crawls it once. Empty means a node that crawls only what peers forward to it |
| `CRAWLER_MAX_CONCURRENT_FETCHES` | `32` | Crawl workers, and therefore the most iterations in flight at once |
| `CRAWLER_MAX_DEPTH` | `6` | Maximum crawl depth from seeds |
| `CRAWLER_REDIS_HOST` / `CRAWLER_REDIS_PORT` | `localhost` / `6379` | Coordination backend |
| `CRAWLER_HEARTBEAT_INTERVAL_SECONDS` | `5.0` | Heartbeat emission period |
| `CRAWLER_HEARTBEAT_LIVENESS_TIMEOUT_SECONDS` | `15.0` | Wall-clock floor on eviction: a node must be silent this long *and* missing from enough observations before it leaves the ring. Keeps the cluster's patience expressed in seconds rather than in however often it happens to look |
| `CRAWLER_HEARTBEAT_TTL_SECONDS` | `30.0` | Expiry on each stored heartbeat; must exceed the interval, or a live node's entry lapses between beats |
| `CRAWLER_HEARTBEAT_MONITOR_INTERVAL_SECONDS` | `10.0` | How often the cluster is observed. Separate from the publish interval: publishing is one write, observing scans every heartbeat |
| `CRAWLER_FAILURE_DETECTION_ENABLED` | `true` | Whether verdicts are acted on. Off still observes and still records conclusions — it just never changes the ring |
| `CRAWLER_FAILURE_HEARTBEAT_TIMEOUT_SECONDS` | `30.0` | How stale a heartbeat may be and still count as present. Catches what the TTL cannot: a key that has not expired but whose contents are old |
| `CRAWLER_FAILURE_SUSPECT_THRESHOLD` | `2` | Consecutive observations a node must be absent from before it is suspected |
| `CRAWLER_FAILURE_UNAVAILABLE_THRESHOLD` | `4` | Consecutive observations before it leaves the ring. Must exceed the suspect threshold, so a node can never be evicted without first being suspected |
| `CRAWLER_FAILURE_KEEP_SUSPECTED_IN_RING` | `true` | Whether suspected nodes keep their domains. Keeping them costs a bounded delay on a real failure; dropping them churns the ring on every transient blip |
| `CRAWLER_REDIS_MAX_CONNECTIONS` | `32` | Connection-pool ceiling |
| `CRAWLER_REDIS_MAX_RETRY_ATTEMPTS` | `3` | Attempts per transient failure |
| `CRAWLER_REDIS_RETRY_BASE_DELAY_SECONDS` | `0.05` | First backoff delay; doubles per retry |
| `CRAWLER_REDIS_RETRY_MAX_DELAY_SECONDS` | `1.0` | Backoff ceiling |
| `CRAWLER_BLOOM_KEY` | `crawler:seen-urls` | Redis key holding the seen-URL bit array |
| `CRAWLER_BLOOM_EXPECTED_ITEMS` | `10000000` | URLs the filter is sized for; exceeding it raises the error rate rather than failing |
| `CRAWLER_BLOOM_FALSE_POSITIVE_RATE` | `0.001` | Target error rate at that capacity; tighter costs memory |
| `CRAWLER_HASH_RING_VIRTUAL_NODES` | `128` | Ring positions per physical node |
| `CRAWLER_FRONTIER_MAX_SIZE` | `100000` | Local frontier capacity; raises `FrontierFullError` when full |
| `CRAWLER_FRONTIER_AGING_INTERVAL` | `100` | Dispatches before a waiting URL is promoted one priority level |
| `CRAWLER_FRONTIER_DURABLE` | `false` | Whether queued work survives the process. Off keeps the frontier purely in memory; on journals it and recovers at startup. Ordering and capacity are identical either way |
| `CRAWLER_FRONTIER_PATH` | `crawler-frontier.db` | Where the journal is kept. **Per node, never shared** — two nodes on one file would each recover the other's URLs and crawl domains they do not own |
| `CRAWLER_FRONTIER_SYNCHRONOUS` | `normal` | What a crash may cost. `normal` survives process kill and OS crash; `full` survives power loss and fsyncs every commit |
| `CRAWLER_FRONTIER_IN_FLIGHT_RETENTION` | `256` | Dispatched URLs the journal remembers, and so the bound on what a crash restores. Keep it well above `CRAWLER_MAX_CONCURRENT_FETCHES`; `crawler validate` warns when it is not |
| `CRAWLER_RATE_DEFAULT_RPS` | `1.0` | Rate a newly seen domain starts at. With adaptation on it is a starting point, not a bound; it must lie within the min/max range |
| `CRAWLER_RATE_BURST_CAPACITY` | `5` | Per-domain burst allowance (bucket capacity). Not adapted — capacity is a property of enforcement, not of what a site tolerates |
| `CRAWLER_RATE_DISPATCH_LOOKAHEAD` | `32` | Candidates inspected per dispatch, for skipping blocked domains |
| `CRAWLER_RATE_ADAPTIVE` | `true` | Whether each domain's rate adapts to what it is observed to tolerate. Off reverts to one fixed rate for every site |
| `CRAWLER_RATE_MIN_RPS` | `0.1` | Floor no domain is taken below. Without it a site that refuses everything would be throttled out of the crawl silently |
| `CRAWLER_RATE_MAX_RPS` | `5.0` | Ceiling no domain is taken above. A site that happens to be fast has not consented to be crawled arbitrarily hard |
| `CRAWLER_RATE_INCREASE_STEP` | `0.1` | Requests per second added by one additive increase |
| `CRAWLER_RATE_DECREASE_MULTIPLIER` | `0.5` | Factor applied on congestion, in `(0, 1)`. The gap between this and the step is what makes AIMD safe |
| `CRAWLER_RATE_SUCCESSES_BEFORE_INCREASE` | `5` | Consecutive prompt successes required before a rate rises. One would oscillate |
| `CRAWLER_RATE_LATENCY_THRESHOLD_SECONDS` | `2.0` | Response time above which a success stops counting towards an increase. Never causes a decrease |
| `CRAWLER_REQUEST_TIMEOUT_SECONDS` | `30.0` | Per-request timeout budget carried on the crawl configuration. The HTTP client's own three budgets below are what the fetcher enforces |
| `CRAWLER_REDIS_DB` | `0` | Redis logical database index |
| `CRAWLER_REDIS_CONNECTION_TIMEOUT_SECONDS` | `5.0` | Budget for establishing a connection and for one command round trip |
| `CRAWLER_USER_AGENT` | `DistributedCrawler/1.0` | Identifies the crawler to every site |
| `CRAWLER_HTTP_CONNECT_TIMEOUT_SECONDS` | `10.0` | Budget for establishing a connection |
| `CRAWLER_HTTP_READ_TIMEOUT_SECONDS` | `30.0` | Budget for any single socket read |
| `CRAWLER_HTTP_TOTAL_TIMEOUT_SECONDS` | `60.0` | Budget for the whole request |
| `CRAWLER_HTTP_MAX_REDIRECTS` | `10` | Redirects followed before giving up |
| `CRAWLER_HTTP_MAX_CONNECTIONS` | `100` | Total pooled connections |
| `CRAWLER_HTTP_MAX_CONNECTIONS_PER_HOST` | `8` | Pooled connections to any one host |
| `CRAWLER_HTTP_MAX_RESPONSE_BYTES` | `10485760` | Largest body accepted, after decompression |
| `CRAWLER_HTTP_ALLOW_PRIVATE_ADDRESSES` | `false` | Whether the crawler may connect to non-public addresses — loopback, RFC 1918, link-local, multicast, unique-local. **Leave this off** unless you are deliberately crawling your own network; a crawl frontier is filled from page content, so one published link is all it takes to aim the crawler at a metadata endpoint or a sibling service |
| `CRAWLER_HTTP_ACCEPT` | `text/html,...` | Default `Accept` header |
| `CRAWLER_HTTP_ACCEPT_LANGUAGE` | `en` | Default `Accept-Language` header |
| `CRAWLER_FORWARDING_LISTEN_HOST` / `CRAWLER_FORWARDING_LISTEN_PORT` | `127.0.0.1` / `8900` | Where the `/enqueue` endpoint binds; loopback by default, so exposing a node to the cluster is deliberate |
| `CRAWLER_FORWARDING_PEERS` | *(empty)* | `node-a=http://host:8900,node-b=…` — static peer addresses; a node with no address for a destination fails with "no address configured" rather than guessing |
| `CRAWLER_FORWARDING_CONNECT_TIMEOUT_SECONDS` | `2.0` | Budget for connecting to a peer |
| `CRAWLER_FORWARDING_TOTAL_TIMEOUT_SECONDS` | `10.0` | Budget for one forwarding attempt |
| `CRAWLER_FORWARDING_MAX_CONNECTIONS` / `CRAWLER_FORWARDING_MAX_CONNECTIONS_PER_HOST` | `64` / `16` | Pooled connections to peers |
| `CRAWLER_FORWARDING_MAX_ENVELOPE_BYTES` | `65536` | Largest accepted request body |
| `CRAWLER_FORWARDING_SEEN_CAPACITY` | `10000` | Envelope ids retained for duplicate suppression |
| `CRAWLER_FORWARDING_MAX_RETRY_ATTEMPTS` | `3` | Attempts per transient forwarding failure |
| `CRAWLER_FORWARDING_RETRY_BASE_DELAY_SECONDS` / `CRAWLER_FORWARDING_RETRY_MAX_DELAY_SECONDS` | `0.05` / `1.0` | Backoff, doubling and capped, with full jitter |
| `CRAWLER_ROBOTS_ENABLED` | `true` | Whether `robots.txt` is obeyed. The one switch here whose default is the strict position |
| `CRAWLER_ROBOTS_TTL_SECONDS` | `3600.0` | How long retrieved rules are used — and how long a `5xx` withholds a host |
| `CRAWLER_ROBOTS_CACHE_SIZE` | `4096` | Origins whose rules are held at once, least-recently-used evicted past that |
| `CRAWLER_ROBOTS_MAX_BYTES` | `524288` | How much of a `robots.txt` is read. RFC 9309 sets the floor at 500 KiB |
| `CRAWLER_ROBOTS_ON_UNREACHABLE` | `deny` | What a `5xx` or an unanswered request means. `deny` is RFC 9309's guidance and the only choice that fails safe |
| `CRAWLER_CANONICAL_ENABLED` | `true` | Whether `<link rel="canonical">` claims are acted on. A claim is honoured only when it names the host that made it; that rule is a security boundary and there is deliberately no setting that relaxes it |
| `CRAWLER_EVENTS_ENABLED` | `true` | Whether domain events are dispatched to subscribers. Off leaves them as log records |
| `CRAWLER_EVENTS_ASYNC` | `false` | Whether delivery is deferred to a background task instead of happening inside `publish` |
| `CRAWLER_EVENTS_QUEUE_CAPACITY` | `4096` | Events held before the queue drops the newest. Ignored when inline |
| `CRAWLER_EVENTS_METRICS` / `..._LOGGING` / `..._DIAGNOSTICS` | `true` | The three built-in subscribers: counters, the uniform stream, the flight recorder |
| `CRAWLER_RETRY_ENABLED` | `true` | Whether a transiently failed fetch is attempted again. Off is exactly the pre-M18 behaviour, `503`s included |
| `CRAWLER_RETRY_MAX_ATTEMPTS` | `3` | Total attempts per URL, the first included. This is the bound: a dead host costs this many requests and no more |
| `CRAWLER_RETRY_BASE_DELAY_SECONDS` | `1.0` | Backoff before the first retry |
| `CRAWLER_RETRY_MULTIPLIER` | `2.0` | Factor the backoff grows by per attempt. `1.0` is a constant delay, which is a legitimate choice |
| `CRAWLER_RETRY_MAX_DELAY_SECONDS` | `60.0` | Ceiling on the backoff, before jitter |
| `CRAWLER_RETRY_JITTER` | `true` | Whether the backoff is spread across the upper half of its value, so two nodes do not return to a host in lockstep |
| `CRAWLER_RETRY_STATUS_CODES` | `408,425,429,500,502,503,504` | Statuses treated as transient. Everything else is an answer about the resource |
| `CRAWLER_OBSERVABILITY_ENABLED` | `true` | Whether `/health`, `/ready`, and `/metrics` are served |
| `CRAWLER_OBSERVABILITY_LISTEN_HOST` | `127.0.0.1` | Interface for the probe endpoint. Containers generally need `0.0.0.0` |
| `CRAWLER_OBSERVABILITY_LISTEN_PORT` | `9100` | Port for the probe endpoint, separate from forwarding so exposure is one decision per audience |
| `CRAWLER_LOG_LEVEL` / `CRAWLER_LOG_FORMAT` | `INFO` / `json` | Structured logging |

The full set, with validation rules, lives in
`src/crawler/core/config/schema.py`.

## Repository layout

```
src/crawler/
  core/            pure domain: config, models, value objects, events,
                   exceptions, ports (Protocols), logging factory
  application/     services orchestrating the domain through ports —
                   CrawlerService (one crawl iteration), routing,
                   deduplication, forwarding, ownership, scheduling,
                   heartbeats, membership, failure detection, recovery,
                   monitoring
  infrastructure/  adapters for the ports
    hashing/       consistent hash ring, hash functions, ownership resolver,
                   URL fingerprinting for deduplication
    persistence/   Redis adapters: membership, heartbeats, rate state,
                   seen-URL Bloom filter (atomic check-and-add),
                   connection pool, retry, JSON serialization;
                   SQLite frontier journal
    scheduling/    LocalFrontier (bounded priority queue with ageing),
                   DurableFrontier (the same port, journalled),
                   TokenBucket, PolitenessController — per-domain gating,
                   AdaptiveRatePolicy + RateController (AIMD),
                   RateFeedbackProcessor — responses to rate observations,
                   ExponentialBackoffRetryPolicy — whether, when, and why
                   a failed fetch is tried again,
                   HeartbeatScheduler — periodic execution with injected
                   clock and sleep, CrawlLoop — the worker pool that runs
                   the crawl
    http/          AiohttpFetcher + HttpSessionProvider (async fetching
                   with a pooled session), BeautifulSoupParser + encoding
                   detection (bytes → discovered URLs),
                   CachingRobotsPolicy + RobotsMatcher (robots.txt),
                   SameHostCanonicalPolicy (canonical claims)
    network/       ForwardingClient + ForwardingServer (one POST /enqueue
                   endpoint), EnvelopeSerializer, PeerDirectory,
                   BoundedEnvelopeRegistry (transport idempotency)
    messaging/     EventDispatcher — inline or queued delivery behind the
                   EventPublisher port, and the built-in subscribers:
                   metrics, logging, diagnostics flight recorder
    observability/ operational HTTP server (/health, /ready, /metrics),
                   metric sources, startup validation, shutdown reporting
  presentation/
    cli/           `crawler` console script
    status/        RingVisualizer — ASCII ring rendering
  bootstrap/       composition root (the only wiring location)
tests/             one module per subsystem, flat; *_support.py builders,
                   conftest.py fixtures, golden/ recorded outputs
docs/              product, architecture, and operational documentation
scripts/           quality gates, documentation checker, golden renderer,
                   and the benchmarks (benchmark_*.py, run_benchmarks.py)
deploy/            Prometheus scrape configuration for the compose cluster
```

## Licence

MIT — see [LICENSE](LICENSE). Runtime dependencies are `aiohttp` (Apache-2.0),
`beautifulsoup4` (MIT), and `redis` (MIT); nothing copyleft is distributed.

## Contributing

Read [`CLAUDE.md`](CLAUDE.md) first — it is the contributor guide as much as
the AI one, and it states the architectural rules a change is expected to
preserve. Then:

```sh
./scripts/check.sh   # every quality gate, in the order CI runs them
```

A change is ready when Ruff, MyPy, the test suite, and
`scripts/check_docs.py` all pass. The last of those verifies the documentation
still matches the repository — counts, event categories, configuration
coverage, and cross-links — because those are the claims that rot silently and
no test catches them.
