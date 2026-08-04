# Session Summary — Distributed Web Crawler

A horizontally scalable web crawler in Python 3.13, built over seven
milestones plus three architectural refinements.

**Status:** the crawl loop is complete from URL submission through fetching
and parsing. What remains is the machinery that keeps it *bounded* —
deduplication, failure recovery, and cross-node transport.

| | |
|---|---|
| Commits | 12 |
| Source files | 84 (`src/`), 30 (`tests/`), 7 (`scripts/`) |
| Tests | **783 passing**, no warnings |
| Type checking | `mypy --strict` clean across 121 files |
| Lint / format | `ruff check` and `ruff format --check` clean |
| Runtime dependencies | `aiohttp`, `beautifulsoup4`, `redis` |
| Dev dependencies | `pytest`, `pytest-asyncio`, `mypy`, `ruff`, `fakeredis`, `testcontainers` |

---

## Architecture

Layered and hexagonal. The dependency rule is strict and one-directional:
outer layers import inner layers, never the reverse.

```
bootstrap/          composition root — the only place objects are wired
  presentation/     CLI, ring visualizer
    infrastructure/ adapters: hashing, persistence, scheduling, http
      application/  services orchestrating the domain through ports
        core/       models, value objects, events, exceptions, ports
```

| Layer | May import |
|---|---|
| `core` | standard library only |
| `application` | `core` |
| `infrastructure` | `core`, `application` |
| `presentation` | `core`, `application`, `bootstrap` |
| `bootstrap` | everything |

`core` has **zero third-party imports** and can be reasoned about without
Redis, aiohttp, or a network. Every boundary the crawler crosses is a
`typing.Protocol` port; adapters satisfy them structurally, so nothing above
infrastructure ever names a vendor type.

### The pipeline

```
URL discovered
     ↓
RoutingService ──normalise──→ canonical URL
     ↓
OwnershipResolver (local hash ring — no Redis on this path)
     ↓
 ┌───┴────┐
local    remote
 ↓         ↓
SchedulerService      ForwardingEnvelope (prepared, not sent)
 ↓
LocalFrontier ── inspect → decide (politeness) → consume
 ↓
FetchContext → AiohttpFetcher → FetchResult (raw bytes)
                                     ↓
                          BeautifulSoupParser → ParseResult
                                     ↓
                          discovered URLs (loop closes once dedup lands)
```

---

## Completed milestones

| # | Commit | Delivered |
|---|---|---|
| 1 | `e062813` | Architectural foundation — layers, ports, config, logging, composition root |
| 2 | `4477d81` | Consistent hash ring — deterministic domain ownership |
| 2.5 | `e1d9251` | Ring visualizer — ASCII rendering for debugging and status |
| 3 | `8c038af` | Redis coordination layer — membership, heartbeats, rate state |
| 3.5 | `8b4bddc` | Membership-only persistence enforced as a standing invariant |
| 4 | `d9c7b0a` | URL execution pipeline — normalisation, routing, frontier, dispatch |
| 4.5 | `5d220dc` | Dispatch abstraction — `DispatchCandidate` / `DispatchDecision` |
| 5 | `b1a5e54` | Local politeness engine — token buckets, Retry-After, domain fairness |
| 5.5 | `40ec5c2` | `RatePolicy` abstraction — deciding a rate vs. enforcing it |
| 6 | `f08604f` | Asynchronous HTTP fetching — pooled session, timeouts, redirects |
| 6.5 | `6887d48` | `FetchContext` abstraction — request metadata vs. result |
| 7 | `11202cc` | HTML parsing — encoding detection, link extraction, canonical/robots |

---

## Important design decisions

### Ownership is computed, never stored

Redis holds **physical node membership only** (`ring:nodes`). It never stores
a `RingSnapshot`, virtual nodes, or domain-to-node assignments. Each node
rebuilds an identical ring locally from three inputs: node IDs from Redis,
the configured virtual-node count, and a deterministic hash function.

Storing a derived conclusion would create a second source of truth that can
only ever disagree with the computation, would need invalidating on every
membership change, and would put a network round trip on the per-URL hot
path that is currently ~2 µs of local arithmetic — one that keeps working
through a Redis outage.

**This separation is mandatory and enforced**, not merely documented:
`tests/test_membership_invariant.py` includes an AST-based guard that fails
if `RingSnapshot`, `VirtualNode`, or `virtual_nodes` is *referenced* anywhere
in `infrastructure/persistence`. It inspects the AST rather than raw text, so
prose saying "we never persist X" passes while an import, attribute access,
or key literal fails.

### Consistent hashing with deterministic ageing

Modulo hashing (`hash(domain) % len(nodes)`) remaps ~83% of domains when a
5-node cluster becomes 6. Consistent hashing moves ~15.5% (measured), and
moved domains land *only* on the joining node.

Virtual nodes (128 per physical node) cut load spread from 216% of fair share
to 20%. Collisions are handled by a **total ordering**
`(hash_position, node_id, virtual_index)` rather than a position-keyed dict —
a dict would silently drop a replica and make results insertion-order
dependent.

The frontier prevents starvation with deterministic ageing borrowed from OS
schedulers:

```
effective_priority = max(HIGH, base − waited_cycles // aging_interval)
```

Once an aged entry reaches `HIGH` it wins on arrival order against every URL
queued *after* it — which is what actually closes the starvation hole. The
wait is bounded by ~2 ageing intervals, and selection stays O(1) because only
three bucket heads are ever compared.

### Politeness gates before removal, not after

A rate-limited URL **stays queued**. It is not popped into a sleeping
coroutine, not buffered aside, not requeued out of order. That constraint is
what shaped the three-step dispatch — inspect, decide, consume — and it is
why the scheduler inspects a bounded *window* of candidates rather than only
the head: a blocked head must not stall the node while eligible work sits
behind it.

Nothing sleeps. `next_wakeup()` computes when the next domain becomes
eligible and returns; waiting is the caller's business.

### Fetching returns bytes; parsing decides encoding

Choosing a character encoding needs the `Content-Type` charset, a
`<meta charset>`, a BOM, and sometimes a guess — all of which require
*reading the document*. Had the fetcher decoded, only the header would have
been available, and a wrong guess is unrecoverable.

HTTP statuses are **answers, not failures**: `404`, `429`, and `500` come
back as `FetchResult`. Only the absence of a response raises.

### One normaliser, shared

The parser normalises extracted links through the *same* `normalize_url` the
router uses. This is a correctness requirement: a second normaliser would
drift, and one page reached two ways would then hash to two ring positions
and be crawled by two nodes, each believing it owned the domain. That failure
would look like a hashing bug rather than a normalisation bug.

### Vendor exceptions never escape infrastructure

`redis.exceptions.*` and `aiohttp.ClientError` are translated at their
package boundaries into `PersistenceError` / `NetworkError`, with the
original chained as `__cause__`. If application code caught a vendor
exception, the port would be a fiction.

`asyncio.CancelledError` is deliberately **not** translated — it is a
`BaseException` and every `except` clause names concrete errors, so a
cancelled fetch unwinds instead of being swallowed.

### All clocks injected

Rate limiting is defined entirely in terms of elapsed time. Nothing in the
algorithms calls `datetime.now()`; a `Clock` is passed in, so tests advance
time by exact amounts and assert exact token counts. **No test sleeps for a
timing assertion.**

---

## Bugs found and fixed during the work

| Bug | Consequence |
|---|---|
| `time_until_next_token` returned an exact quotient | `datetime` truncates to microseconds, so a caller waiting the reported time for a rate like 3/s woke 0.000001 tokens short and **spun** — the exact busy-wait the method exists to prevent. Now rounds up to microsecond resolution. |
| aiohttp `max_redirects` raises when the count *reaches* the limit | The configured value silently allowed one fewer redirect than documented; `max_redirects=1` permitted **zero**. The fetcher now adds one, and tests pin both sides of the boundary. |
| Adapter logs duplicated service logs at INFO | Fixed in three milestones (ring, Redis membership, politeness): adapters log at DEBUG, services own the INFO narrative. |
| `TCPConnector(enable_cleanup_closed=True)` | Emitted a `DeprecationWarning` on Python 3.13 where the CPython bug is fixed. Removed. |
| Dead code | A `log_blocked` method nothing called, two unused fetcher helpers, and a `NotImplementedError` placeholder in a test helper — all removed. |

Three of my own test bugs were also fixed rather than papered over: a total
timeout below the connect timeout (the schema correctly rejected it), a
`/chain/0` URL that was one redirect where two were needed, and a token
assertion that ignored bucket capacity.

---

## Testing approach

**783 tests, none flaky.** Every statistical assertion is seeded; every
timing assertion uses an injected clock.

- **Redis** — integration tests run against a real implementation chosen by
  fidelity: an external server via `CRAWLER_TEST_REDIS_URL`, else
  Testcontainers when a Docker daemon is up, else in-process `fakeredis`.
  The choice is printed in the pytest header. **No mocks.**
- **HTTP** — every fetcher test runs against a real `aiohttp.web` server on
  an ephemeral port. Mocking the client would have asserted only that the
  fetcher called the methods I imagined; redirect following, decompression,
  and timeouts all live *inside* aiohttp.
- **Determinism** — ownership is verified identical across four different
  `PYTHONHASHSEED` values in subprocesses, since `NodeID.__hash__` derives
  from Python's randomised string hash.
- **Golden files** — ring visualizer output, pinned to LF via
  `.gitattributes` so a Windows checkout cannot rewrite them.

### ⚠️ Caveat on the Redis tests

This machine has **no Docker daemon and no Redis server**, so the 100 Redis
integration tests ran against `fakeredis` — a real in-process implementation
of the command set, not a mock. TTL expiry, `SCAN` paging, and `MULTI`/`EXEC`
are genuinely exercised, but **confirming against a real server is
recommended**:

```sh
CRAWLER_TEST_REDIS_URL=redis://localhost:6379/0 uv run pytest
```

---

## Measured performance

| Component | Result |
|---|---|
| Ring lookup | ~2 µs; 4× virtual nodes costs only +12% |
| Frontier enqueue / dequeue | 2.7 µs / 1.7 µs at 100k depth |
| Frontier snapshot | 8 µs at full depth (O(1), not O(n)) |
| Politeness eligibility check | 0.7 µs |
| Dispatch decision (32-candidate window) | 48 µs — flat from 1k to 10k domains |
| HTTP warm fetch | 0.54 ms (cold 1.61 ms) |
| Connection pooling | **2.9× faster** than a fresh connection per request |
| HTML parse | 3.2 ms/page, ~300 pages/s, ~15,500 links/s |

---

## Pending work

Nothing is blocked; each item has a named seam.

| Milestone | Lands in | Seam that already exists |
|---|---|---|
| **Bloom filter / deduplication** | `infrastructure/persistence` | `BloomRepository` port; parser preserves duplicates deliberately |
| **Adaptive rate control (AIMD)** | `infrastructure/scheduling` | Replaces `ConstantRatePolicy`; `PolitenessController.record_feedback` and `TokenBucket.set_refill_rate` are wired |
| **Cross-node forwarding** | `infrastructure/messaging` | `ForwardingEnvelope` is built and returned; only transport is missing |
| **Heartbeat monitoring & failure recovery** | `application` | `HeartbeatRepository` implemented with TTLs; `NodeStatus` and liveness config exist |
| **Frontier persistence** | `infrastructure/persistence` | `FrontierRepository` port, distinct from the in-process `Frontier` |
| **Crawl loop orchestration** | `application` | `CrawlerService` skeleton; `dispatch_next()` → `fetch()` → `parse()` all exist |
| **robots.txt** | `infrastructure/http` | `RobotsDirective` recorded but not obeyed |
| **Docker / deployment** | — | Not started |

### Two hazards to carry forward

1. **The inspect-to-consume window.** Dispatch currently has *no suspension
   point* between `peek_candidates` and `take`, so the entry consumed is
   necessarily the one inspected. A gate that awaits I/O — an AIMD policy
   reading a token bucket from Redis — breaks that, and concurrent
   dispatchers would then need the window closed explicitly. Documented in
   `SchedulerService`'s docstring and `Architecture.md`.

2. **Virtual-node count is not shared state.** It is deployment
   configuration by design, so nodes configured differently would build
   different rings from identical membership. Keeping it uniform is an
   operational requirement.

---

## Suggested next steps

1. **Verify against real Redis** — `CRAWLER_TEST_REDIS_URL=… uv run pytest`.
   Cheapest way to retire the one caveat in this summary.
2. **Bloom filter / deduplication** — the loop currently has no cycle
   protection, so it is the highest-value next milestone. Its absence is
   the reason the pipeline is not yet self-sustaining.
3. **Crawl loop orchestration** — wires `dispatch → fetch → parse → route`
   into a running worker. Small, since every piece exists.
4. **Heartbeat monitoring and ownership reassignment** — makes the cluster
   survive a node loss.
5. **Adaptive rate control** — replaces one class, no other changes needed.

---

## Running it

```sh
uv sync
uv run crawler check-config      # validate configuration
uv run pytest                    # 783 tests
./scripts/check.ps1              # every quality gate (Windows)
./scripts/check.sh               # every quality gate (POSIX)
```

Benchmarks: `benchmark_hashring.py`, `benchmark_frontier.py`,
`benchmark_politeness.py`, `benchmark_redis.py`, `benchmark_fetcher.py`,
`benchmark_parser.py` — all in `scripts/`, all dependency-free.

Full design rationale is in [docs/Architecture.md](docs/Architecture.md).
