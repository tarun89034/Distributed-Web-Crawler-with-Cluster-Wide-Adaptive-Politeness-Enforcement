# Distributed Web Crawler

A horizontally scalable web crawler coordinated through Redis, consistent
hashing, and per-domain rate limiting.

**Status: Milestone 10 — cluster observation.** A discovered URL is
normalised, checked against a cluster-wide seen-URL filter, routed to its
owning node (and delivered there if that node is not this one), queued in a
bounded local frontier, ordered by priority with deterministic ageing, gated
by a per-domain token bucket, fetched over HTTP, and parsed into more
discovered URLs — a loop that terminates, because repeats are recognised once
for the whole cluster. Nodes now also **publish heartbeats and observe each
other**, so the cluster has a factual record of who is present. It does not
yet decide that anyone has *failed*: that is failure detection, and it is
deliberately the next milestone. See
[docs/Architecture.md](docs/Architecture.md) for the design.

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
caller could forget to consult, and the backoff is the existing `RetryPolicy`,
imported rather than restated.

The parser answers the encoding question the fetcher deliberately left open
— `Content-Type` charset, then `<meta charset>`, then a BOM, then UTF-8 —
and never passes over a decoding failure silently. It extracts links,
resolves them against the document (honouring `<base href>`), and normalises
them through the *same* `normalize_url` the router uses, so one page reached
two ways cannot produce two identities and get crawled twice.

It records `<link rel="canonical">` and `<meta name="robots">` without
obeying either: acting on them is a crawl decision needing context the parser
does not have.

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
| `CRAWLER_MAX_DEPTH` | `6` | Maximum crawl depth from seeds |
| `CRAWLER_REDIS_HOST` / `CRAWLER_REDIS_PORT` | `localhost` / `6379` | Coordination backend |
| `CRAWLER_HEARTBEAT_INTERVAL_SECONDS` | `5.0` | Heartbeat emission period |
| `CRAWLER_HEARTBEAT_LIVENESS_TIMEOUT_SECONDS` | `15.0` | Silence before a node is declared dead |
| `CRAWLER_HEARTBEAT_TTL_SECONDS` | `30.0` | Expiry on each stored heartbeat; must exceed the interval, or a live node's entry lapses between beats |
| `CRAWLER_HEARTBEAT_MONITOR_INTERVAL_SECONDS` | `10.0` | How often the cluster is observed. Separate from the publish interval: publishing is one write, observing scans every heartbeat |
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
| `CRAWLER_RATE_DEFAULT_RPS` | `1.0` | Default per-domain request rate (token refill) |
| `CRAWLER_RATE_BURST_CAPACITY` | `5` | Per-domain burst allowance (bucket capacity) |
| `CRAWLER_RATE_DISPATCH_LOOKAHEAD` | `32` | Candidates inspected per dispatch, for skipping blocked domains |
| `CRAWLER_USER_AGENT` | `DistributedCrawler/1.0` | Identifies the crawler to every site |
| `CRAWLER_HTTP_CONNECT_TIMEOUT_SECONDS` | `10.0` | Budget for establishing a connection |
| `CRAWLER_HTTP_READ_TIMEOUT_SECONDS` | `30.0` | Budget for any single socket read |
| `CRAWLER_HTTP_TOTAL_TIMEOUT_SECONDS` | `60.0` | Budget for the whole request |
| `CRAWLER_HTTP_MAX_REDIRECTS` | `10` | Redirects followed before giving up |
| `CRAWLER_HTTP_MAX_CONNECTIONS` | `100` | Total pooled connections |
| `CRAWLER_HTTP_MAX_CONNECTIONS_PER_HOST` | `8` | Pooled connections to any one host |
| `CRAWLER_HTTP_MAX_RESPONSE_BYTES` | `10485760` | Largest body accepted, after decompression |
| `CRAWLER_FORWARDING_LISTEN_HOST` / `..._PORT` | `127.0.0.1` / `8900` | Where the `/enqueue` endpoint binds; loopback by default, so exposing a node to the cluster is deliberate |
| `CRAWLER_FORWARDING_PEERS` | *(empty)* | `node-a=http://host:8900,node-b=…` — static peer addresses; a node with no address for a destination fails with "no address configured" rather than guessing |
| `CRAWLER_FORWARDING_CONNECT_TIMEOUT_SECONDS` | `2.0` | Budget for connecting to a peer |
| `CRAWLER_FORWARDING_TOTAL_TIMEOUT_SECONDS` | `10.0` | Budget for one forwarding attempt |
| `CRAWLER_FORWARDING_MAX_CONNECTIONS` / `..._PER_HOST` | `64` / `16` | Pooled connections to peers |
| `CRAWLER_FORWARDING_MAX_ENVELOPE_BYTES` | `65536` | Largest accepted request body |
| `CRAWLER_FORWARDING_SEEN_CAPACITY` | `10000` | Envelope ids retained for duplicate suppression |
| `CRAWLER_FORWARDING_MAX_RETRY_ATTEMPTS` | `3` | Attempts per transient forwarding failure |
| `CRAWLER_FORWARDING_RETRY_BASE_DELAY_SECONDS` / `..._MAX_...` | `0.05` / `1.0` | Backoff, doubling and capped, with full jitter |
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
    hashing/       consistent hash ring, hash functions, ownership resolver,
                   URL fingerprinting for deduplication
    persistence/   Redis adapters: membership, heartbeats, rate state,
                   seen-URL Bloom filter (atomic check-and-add),
                   connection pool, retry, JSON serialization
    scheduling/    LocalFrontier (bounded priority queue with ageing),
                   TokenBucket, PolitenessController — per-domain gating,
                   HeartbeatScheduler — periodic execution with injected
                   clock and sleep
    http/          AiohttpFetcher + HttpSessionProvider (async fetching
                   with a pooled session), BeautifulSoupParser + encoding
                   detection (bytes → discovered URLs)
    network/       ForwardingClient + ForwardingServer (one POST /enqueue
                   endpoint), EnvelopeSerializer, PeerDirectory,
                   BoundedEnvelopeRegistry (transport idempotency)
    messaging/     filled in by later milestones
  presentation/
    cli/           `crawler` console script
    status/        RingVisualizer — ASCII ring rendering
  bootstrap/       composition root (the only wiring location)
tests/             config, value objects, models, errors, hash ring,
                   ownership, visualization (+ golden/ fixtures)
docs/              architecture documentation
scripts/           quality-gate runners, hash-ring benchmark, golden renderer
```
