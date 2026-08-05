# Session Summary 2 — Distributed Web Crawler

Continues [SESSION_SUMMARY.md](SESSION_SUMMARY.md), which covered milestones
1–7. This session added milestones 8–10 and three architectural refinements.

**Status:** the cluster is now real. Nodes cooperate over the network,
recognise work they have already done, and observe one another. What is
missing is the loop that drives it: every component is built and tested, but
nothing yet runs `dispatch → fetch → parse → dedup → route` in a cycle.

| | |
|---|---|
| Commits | 19 total (6 this session) |
| Source files | 107 (`src/`), 36 (`tests/`), 10 (`scripts/`) |
| Tests | **1,144 passing**, no warnings |
| Type checking | `mypy --strict` clean across 153 files |
| Lint / format | `ruff check` and `ruff format --check` clean |
| This session | 59 files changed, +11,038 / −91 lines |
| Runtime dependencies | `aiohttp`, `beautifulsoup4`, `redis` |

---

## Current architecture

Unchanged in shape from milestone 1. The dependency rule still holds: outer
layers import inner layers, never the reverse.

```
bootstrap/          composition root — the only place objects are wired
  presentation/     CLI, ring visualizer
    infrastructure/ adapters: hashing, persistence, scheduling, http, network
      application/  services orchestrating the domain through ports
        core/       models, value objects, events, exceptions, ports
```

`core` still has **zero third-party imports**. One new infrastructure
package was added this session — `infrastructure/network/` — and one port
moved into core (`URLFingerprinter`, because two layers now name it and
application may not import infrastructure).

### The pipeline as it stands

```
URL discovered
     ↓
DeduplicationService ── seen? ──▶ dropped        ← milestone 9
     ↓ new
RoutingService ──normalise──→ canonical URL
     ↓
OwnershipResolver (local hash ring — no Redis on this path)
     ↓
 ┌───┴────┐
local    remote
 ↓         ↓
SchedulerService      ForwardingService ──▶ POST /enqueue on the owner
 ↓                                              ↓                ← milestone 8
LocalFrontier ── inspect → decide → consume    that node's LocalFrontier
 ↓
FetchContext → AiohttpFetcher → FetchResult (raw bytes)
                                     ↓
                          BeautifulSoupParser → ParseResult
                                     ↓
                          discovered URLs ── back to the top
                          (no orchestrator runs this cycle yet)
```

Running alongside, on their own schedulers:

```
HeartbeatPublisher ──▶ heartbeat:{node}  ◀── MembershipMonitor      ← milestone 10
                                                    ↓
                                        MembershipSnapshot → MembershipDiff
```

---

## Completed milestones

Milestones 1–7 are in [SESSION_SUMMARY.md](SESSION_SUMMARY.md). This session:

| # | Commit | Delivered |
|---|---|---|
| 8 | `2796916` | Cross-node forwarding — `ForwardingTransport` port, HTTP client/server, one `POST /enqueue` endpoint, envelope serialization, transport idempotency, retry |
| 8.5 | `9857079` | `ForwardingResult` — acknowledgement separated from the transport's own record |
| 9 | `822290c` | Distributed URL deduplication — Bloom filter with atomic `check_and_add`, `URLFingerprint`, `BloomSnapshot` |
| 9.5 | `e557abf` | `DeduplicationResult` — the verdict carries the confidence that qualifies it |
| 10 | `615b3b2` | Cluster observation — heartbeat publication, membership monitoring, `MembershipSnapshot`, `HeartbeatScheduler` |
| 10.5 | `4313faa` | `MembershipDiff` — membership changes represented explicitly |

---

## Remaining milestones

Nothing is blocked; each has a named seam.

| Milestone | Lands in | Seam that already exists |
|---|---|---|
| **Crawl loop orchestration** | `application` | `CrawlerService` skeleton; every step it needs is built and tested |
| **Failure detection & ownership reassignment** | `application` | `MembershipDiff` per observation; `liveness_timeout_seconds` configured and unread; `NodeStatus.SUSPECTED`/`DEAD` defined and unused; `OwnershipService.remove_node` implemented |
| **Adaptive rate control (AIMD)** | `infrastructure/scheduling` | Replaces `ConstantRatePolicy`; `record_feedback` and `set_refill_rate` wired |
| **Frontier persistence** | `infrastructure/persistence` | `FrontierRepository` port, distinct from the in-process `Frontier` |
| **Status / monitoring** | `presentation/status` | `StatusReporter` port; `MonitoringService` skeleton; `MembershipSnapshot` and `BloomSnapshot` ready to render |
| **Event dispatcher** | `infrastructure/messaging` | 28 events defined in `core.events`, currently emitted as structured logs |
| **robots.txt** | `infrastructure/http` | `RobotsDirective` recorded by the parser but not obeyed |
| **Docker / deployment** | — | Not started |

---

## Important design decisions

### Ownership is decided once, by the sender

The receiving node never recomputes ownership. It checks only that an
arriving envelope names *it*, and answers `409` otherwise.

Recomputing would give the cluster two authorities on one question. They
agree while membership is identical — and during a scale event, briefly, it
is not. A receiver with a momentarily stale ring would reject an envelope the
sender's ring still says belongs there, the sender would resend, and routine
membership change would turn into work bouncing between nodes. The failure
would look like a networking fault while being a consistency fault.

### Two kinds of "don't do this twice", deliberately not merged

| | `EnvelopeRegistry` (m8) | `BloomRepository` (m9) |
|---|---|---|
| Question | "Did I already admit this *delivery*?" | "Has this *page* ever been discovered?" |
| Key | `EnvelopeID` — a transmission | `URLFingerprint` — an address |
| Scope | One node, seconds | Whole cluster, the entire crawl |
| Storage | Bounded in-memory LRU, forgetful by design | Shared Redis bit array, permanent |
| Exactness | Exact | Probabilistic, one-sided |

Two independent discoveries of the same URL are two envelopes with two ids,
and the transport admits **both** — nothing was retried, so transport
idempotency has no opinion. Only the Bloom filter recognises them as one
page. Merging them would be wrong in both directions: a Bloom false positive
is harmless for a seen URL and destructive for a distinct piece of forwarded
work, and routing every arriving envelope through a shared store would put a
network round trip in front of the check that exists to make the network safe.

### `check_and_add` is atomic, and the unsafe version is unreachable

`BloomRepository` offers exactly one mutating operation. There is no
`contains` and no `add`, because a read followed by a write is not a rare
interleaving under crawler load — it is the *expected* one. Many nodes, many
workers, popular URLs linked from every page: both nodes read all-zero, both
write, both crawl. It would look correct in a single-threaded test and fail
in production.

The *k* `GETBIT`s and *k* `SETBIT`s run in one `MULTI`/`EXEC`.
`test_the_port_offers_no_unsafe_decomposition` asserts the port's method set
exactly, so the convenience cannot be quietly added back.

### Observation is separated from failure detection

`NodeDisappeared` means *missing from the latest observation*. It does not
mean *failed*. A node leaves an observation when it shuts down cleanly, when
it is mid-redeploy, when it was briefly slow enough for its TTL to lapse — or
when the **observer's** read came back short. Only some are failures.

That distinction is enforced in three places, not merely documented: the
event logs at INFO rather than WARNING (a clean shutdown produces it), the
record carries an explicit `interpretation` field, and a failed read leaves
the previous snapshot in place rather than manufacturing a cluster-wide
disappearance out of a store timeout.

Detection is *policy* — how long an absence must persist, how many
observations must agree. Policy gets tuned and rewritten; observation does
not. Keeping them apart also means observation is safe enough to run from day
one, because nothing in it can take a node out of service.

### Comparing is not judging

`MembershipDiff` computes *what moved*; a future detector decides *whether it
matters*. Splitting them keeps set arithmetic (one right answer, nothing to
configure) out of the same file as thresholds (endlessly tuned), and lets a
status endpoint or metrics exporter have the comparison without inheriting a
policy it never asked for.

### Errors carry their own retry semantics

Transience is expressed in the exception *type*, not in a predicate over
status codes a caller could forget to consult:

```
NetworkError
 └── ForwardingError
      ├── ForwardingUnavailableError  ← the only thing retried
      │    └── ForwardingTimeoutError
      ├── EnvelopeRejectedError       (permanent: the peer said no)
      └── EnvelopeFormatError         (permanent: the bytes are not an envelope)
```

`400`, `404`, `409`, and any unrecognised status are never retried. `503` is
— a full frontier is backpressure, not failure, so the envelope waits in the
sender's memory rather than being dropped by a receiver that could not hold
it.

### Nothing in business logic sleeps

`HeartbeatPublisher` publishes once and returns; `MembershipMonitor` observes
once and returns. `HeartbeatScheduler` (infrastructure) owns the loop, the
background task, and the sleep — the same split the politeness engine makes.
Two tests assert it against the AST, so a stray `asyncio.sleep` in either
service fails the build.

Every clock and every sleep is injected, so **the entire milestone-10 suite
runs on a synthetic timeline with no timing assertions at all**.

### Wire formats are named and pinned

Three digests are effectively wire formats — changing any reshuffles state
cluster-wide:

- `Sha256HashFunction` → ring placement
- `URLFingerprint` → Bloom bit positions
- the envelope's versioned JSON → cross-node payloads

`URLFingerprinter` *uses* a `HashFunction` (no duplicated hashing logic) but
the coupling is an injected argument, never implicit: swapping the ring's
digest for something faster must not silently reset every bit in the
seen-URL filter.

Heartbeat `status` and `version` were added as **optional on read** with the
schema version deliberately not bumped — a node that rejected older payloads
would report its peers as absent for the whole of a rolling upgrade.

---

## APIs implemented

### Ports (`crawler.core.interfaces`) — 19

Added this session: `ForwardingTransport`, `EnvelopeRegistry`,
`URLFingerprinter`. Rewritten: `BloomRepository` (`add`/`might_contain` →
atomic `check_and_add` + `snapshot`).

```
BloomRepository  ConfigurationProvider  DispatchGate  EnvelopeRegistry
Fetcher  ForwardingTransport  Frontier  FrontierRepository  HashRing
HeartbeatRepository  OwnershipRepository  OwnershipResolver  Parser
RatePolicy  RateRepository  RingMembershipRepository  Scheduler
StatusReporter  URLFingerprinter
```

### Application services — 9

| Service | Operation | Returns |
|---|---|---|
| `DeduplicationService` | `check_and_add(url)` / `filter_new(urls)` / `decide_all(urls)` / `snapshot()` | `DeduplicationResult` |
| `ForwardingService` | `forward(envelope)` / `accept(envelope)` | `ForwardingResult` / `bool` |
| `HeartbeatPublisher` | `publish()` | `Heartbeat` |
| `MembershipMonitor` | `observe()`, `latest`, `latest_diff` | `MembershipSnapshot` |
| `RoutingService` | `route(url, …)` / `owns(url)` | `ForwardingEnvelope \| None` |
| `SchedulerService` | `submit` / `dispatch_next` / `next_wakeup` / `snapshot` | `QueueEntry \| None` |
| `OwnershipService` | `register_node` / `remove_node` / `owner_for` | `NodeID` |
| `CrawlerService` | — | **skeleton** |
| `MonitoringService` | — | **skeleton** |

### Infrastructure adapters added

- `infrastructure/network/` — `ForwardingClient`, `ForwardingServer`,
  `EnvelopeSerializer`, `PeerDirectory`, `BoundedEnvelopeRegistry`,
  `ForwardingReceipt`, error translation, transport retry
- `infrastructure/persistence/` — `BloomFilter` (sizing + bit placement),
  `RedisBloomRepository`
- `infrastructure/hashing/` — `Sha256UrlFingerprinter`
- `infrastructure/scheduling/` — `HeartbeatScheduler`

### Models and value objects added

`BloomSnapshot`, `DeduplicationResult`, `ForwardingResult`,
`MembershipSnapshot`, `MembershipDiff`, `NodeStatusChange`; value objects
`EnvelopeID`, `URLFingerprint`. `ForwardingEnvelope` gained `envelope_id`
and `created_at`; `Heartbeat` gained `status` and `version`.

### Events — 28 concrete events, 10 added

`EnvelopeSent`, `EnvelopeReceived`, `EnvelopeRejected`, `EnvelopeRetried`,
`URLAccepted`, `URLSeen`, `HeartbeatPublished`, `MembershipObserved`,
`NodeAppeared`, `NodeDisappeared`. (No `BloomFilterExpanded` — the filter is
fixed-size and never expands; saturation is reported via a WARNING on
`snapshot()` instead.)

### Configuration — 50 `CRAWLER_*` variables

Added: 12 `CRAWLER_FORWARDING_*` and
`CRAWLER_HEARTBEAT_MONITOR_INTERVAL_SECONDS`. The `CRAWLER_BLOOM_*` settings
already existed from milestone 1 — this session was the first to read them.

---

## Files changed

59 files, +11,038 / −91. One deletion: `heartbeat_service.py` — its
publishing half became `HeartbeatPublisher`, and its other stated half
("evaluates peer liveness") is failure detection, so leaving the skeleton
would have been a placeholder.

**New source (24)**

```
core/interfaces/       fingerprinting.py  forwarding.py
core/models/           bloom.py  deduplication.py  membership.py
core/value_objects/    envelope_id.py  url_fingerprint.py
application/services/  deduplication_service.py  forwarding_service.py
                       heartbeat_publisher.py  membership_monitor.py
infrastructure/network/    __init__.py  client.py  errors.py  idempotency.py
                           peers.py  receipt.py  retry.py  serialization.py
                           server.py
infrastructure/persistence/ bloom_filter.py  bloom_repository.py
infrastructure/hashing/     fingerprint.py
infrastructure/scheduling/  heartbeat_scheduler.py
```

**New tests (6)** — `test_forwarding.py`, `test_bloom.py`,
`test_membership.py`, plus `forwarding_support.py`, `bloom_support.py`,
`membership_support.py`

**New benchmarks (3)** — `benchmark_forwarding.py`, `benchmark_bloom.py`,
`benchmark_membership.py`

**Modified (23)** — config schema/loader, events, exceptions, interfaces,
models, value objects, `routing_service.py`, `composition.py`, persistence
serialization and keys, `README.md`, `docs/Architecture.md`, three test files

---

## Measured performance

| Component | Result |
|---|---|
| Envelope encode / decode | 6.9 µs / 10.9 µs, ~299 bytes on the wire |
| Forwarding, 1,000 sequential | 0.38 ms each (~2,600/s) |
| Forwarding, 10,000 concurrent | ~3,620 envelopes/s, flat from 1k to 10k |
| URL fingerprint | 1.05 µs |
| Bloom bit placement (*k*=7) | 1.45 µs |
| Bloom insert / lookup | 7.6 µs (~131k/s) / 4.0 µs (~253k/s) |
| Bloom memory | 1.14 MiB per 1M URLs — 9.6 bits/URL, **72× smaller** than the URL set |
| Bloom false-positive rate | 0.00956 measured vs 0.01 target (predicted 0.01004) |
| Bloom insertion estimator | 999,953 against 1,000,000 actual (0.005% error) |
| Heartbeat publish | 4.9 µs (~204k/s), flat in cluster size |
| Membership observation | 0.10 ms @ 100 nodes, 0.90 ms @ 1,000 (linear) |

---

## Caveats to carry forward

1. **No Redis server on this machine.** All repository tests ran against
   `fakeredis` — a real in-process implementation, not a mock — so behaviour
   is verified, but the Redis sections of `benchmark_bloom.py` and
   `benchmark_membership.py` skipped, and per-round-trip cost through a real
   server is unmeasured. Fix with
   `CRAWLER_TEST_REDIS_URL=redis://localhost:6379/0 uv run pytest` and
   `CRAWLER_REDIS_HOST=localhost uv run python scripts/benchmark_bloom.py`.

2. **The envelope wire version is coupled to the storage schema version.**
   `ENVELOPE_SCHEMA_VERSION` imports `SCHEMA_VERSION` from the persistence
   codec, per "do not invent another serializer". One cluster-wide payload
   version is a real benefit, but bumping the heartbeat format would bump the
   forwarding format too, and old nodes would reject envelopes that never
   changed. Splitting them is a two-line change.

3. **The inspect-to-consume window** (from milestone 4.5) is still open:
   dispatch has no suspension point between `peek_candidates` and `take`, so
   an AIMD policy that awaits I/O would break the assumption and concurrent
   dispatchers would need the window closed explicitly.

4. **Virtual-node count is not shared state** — deployment configuration by
   design, so it must be held uniform across nodes. The same now applies to
   the Bloom filter's sizing: `expected_items` and `false_positive_rate`
   determine which bits a URL occupies, so nodes configured differently would
   write two incompatible layouts into one array.

---

## Next recommended task

**Crawl loop orchestration** (`CrawlerService`).

Every piece it needs exists, is tested, and is wired at the composition root
— but nothing runs them in sequence, so the crawler still cannot crawl. It is
the only remaining gap between "a library of correct parts" and "a working
crawler", and it is small precisely because the parts are done:

```python
while True:
    entry = await scheduler.dispatch_next()      # exists
    if entry is None:
        await sleep_until(await scheduler.next_wakeup())
        continue
    result = await fetcher.fetch(FetchContext(entry=entry, ...))   # exists
    parsed = parser.parse(result)                                   # exists
    for url in await dedup.filter_new(parsed.discovered_urls):      # exists
        envelope = await router.route(url, depth=entry.depth + 1)   # exists
        if envelope is not None:
            await forwarding.forward(envelope)                      # exists
```

Two wiring notes for whoever picks it up:

- `CrawlerService.__init__` currently takes `BloomRepository` directly. It
  should take `DeduplicationService` instead — the port is deliberately not
  the application-facing surface.
- It also takes `FrontierRepository`, which is still unimplemented. The
  in-process `Frontier` is what the loop actually dispatches from; durable
  storage is a separate milestone.

The natural alternative is **failure detection**, which milestone 10.5 set
up deliberately: it consumes `MembershipDiff`, applies the already-configured
`liveness_timeout_seconds`, and calls the already-implemented
`OwnershipService.remove_node`. Take that first if finishing the cluster
story matters more than making the crawler run.

---

## Running it

```sh
uv sync
uv run crawler check-config      # validate configuration
uv run pytest                    # 1,144 tests
./scripts/check.ps1              # every quality gate (Windows)
./scripts/check.sh               # every quality gate (POSIX)
```

Benchmarks in `scripts/`: `benchmark_hashring.py`, `benchmark_frontier.py`,
`benchmark_politeness.py`, `benchmark_redis.py`, `benchmark_fetcher.py`,
`benchmark_parser.py`, `benchmark_forwarding.py`, `benchmark_bloom.py`,
`benchmark_membership.py` — all dependency-free.

Full design rationale is in [docs/Architecture.md](docs/Architecture.md).
