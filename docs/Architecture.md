# Architecture

This document describes the architectural foundation of the distributed web
crawler: the layering rules, the hexagonal (ports & adapters) structure, how
dependency injection works, and how every future milestone slots into the
skeleton without restructuring it.

## Layered Architecture

The codebase is divided into four layers plus a composition root. The
dependency rule is strict and one-directional: **outer layers import inner
layers, never the reverse.**

```
┌────────────────────────────────────────────────────┐
│ bootstrap (composition root)                       │
│  ┌──────────────────────────────────────────────┐  │
│  │ presentation (cli, status)                   │  │
│  │  ┌────────────────────────────────────────┐  │  │
│  │  │ infrastructure (adapters)              │  │  │
│  │  │  ┌──────────────────────────────────┐  │  │  │
│  │  │  │ application (services, use cases)│  │  │  │
│  │  │  │  ┌────────────────────────────┐  │  │  │  │
│  │  │  │  │ core (models, ports, …)    │  │  │  │  │
│  │  │  │  └────────────────────────────┘  │  │  │  │
│  │  │  └──────────────────────────────────┘  │  │  │
│  │  └────────────────────────────────────────┘  │  │
│  └──────────────────────────────────────────────┘  │
└────────────────────────────────────────────────────┘
```

| Layer | Package | Contains | May import |
|---|---|---|---|
| Core | `crawler.core` | value objects, models, events, exceptions, ports, config schema, logging factory | standard library only |
| Application | `crawler.application` | services and use cases orchestrating the domain | `core` |
| Infrastructure | `crawler.infrastructure` | adapters implementing the ports (Redis, HTTP, hashing…) | `core`, `application` |
| Presentation | `crawler.presentation` | CLI, status surfaces | `core`, `application`, `bootstrap` |
| Composition root | `crawler.bootstrap` | the one place objects are wired together | everything |

Consequences:

- `core` has **zero third-party dependencies**. It can be imported, tested,
  and reasoned about without Redis, an event loop, or a network.
- Circular imports are structurally impossible: each package only imports
  downward, and within `core` the internal order is
  `exceptions → value_objects → domain → models → events/config → interfaces`.
- Deleting `infrastructure` entirely would still leave a compiling,
  fully-typed domain — which is precisely the state of this milestone.

## Hexagonal Architecture (Ports & Adapters)

Every boundary the crawler crosses is expressed as a **port** — a
`typing.Protocol` in `crawler.core.interfaces`:

| Port | Boundary it abstracts |
|---|---|
| `OwnershipRepository`, `HeartbeatRepository`, `FrontierRepository`, `RateRepository`, `BloomRepository` | cluster state persistence (Redis) |
| `Fetcher` | outbound HTTP |
| `Parser` | HTML link extraction |
| `ForwardingTransport` | carrying an envelope to the node that owns its URL |
| `EnvelopeRegistry` | remembering deliveries already admitted (transport idempotency) |
| `HashRing` | consistent hashing of domains onto nodes |
| `Scheduler` | politeness-aware dispatch of frontier entries |
| `StatusReporter` | monitoring/status output |
| `ConfigurationProvider` | where configuration comes from |

Application services depend **only** on these protocols. Adapters live in
`crawler.infrastructure` and are injected at the composition root. Swapping
Redis for another store, or the HTTP client for a stub in tests, changes no
line of core or application code.

### Why `typing.Protocol` instead of ABCs

Protocols were chosen deliberately over `abc.ABC`:

1. **Structural typing** — an adapter satisfies a port by having the right
   methods, without importing or inheriting from it. Infrastructure never
   needs a nominal dependency on the interface module, which keeps coupling
   minimal and avoids inheritance trees.
2. **Zero runtime cost and no metaclass conflicts** — protocols are erased at
   runtime; there is no registration, no `__init_subclass__` interplay with
   dataclasses or third-party base classes.
3. **Test doubles for free** — a test can pass any object with matching
   methods (including a tiny hand-written stub); mypy verifies conformance
   statically, which is stronger than an ABC's runtime `TypeError`.
4. **`ConfigLoader` already demonstrates the payoff** — it satisfies
   `ConfigurationProvider` without referencing it.

## Configuration

Configuration follows a three-part design:

- **Schema** (`core/config/schema.py`) — immutable, keyword-only frozen
  dataclasses (`CrawlerConfig`, `RedisConfig`, …) that validate their own
  invariants in `__post_init__`. If an `ApplicationConfig` exists, it is
  valid; invalid configuration cannot propagate.
- **Source** (`core/config/source.py`) — a `ConfigSource` protocol yielding
  raw strings. `EnvironmentConfigSource` is the *only* code in the repository
  that reads `os.environ`; `MappingConfigSource` makes tests hermetic.
- **Loader** (`core/config/loader.py`) — maps `CRAWLER_*` keys to typed
  values with defaults, raising `ConfigurationError` on parse failures.

Configuration values stay primitives (`str`, `int`, `float`). Converting a
`node_id` string into a `NodeID` value object is the composition root's job:
this keeps the config system independent of the domain model.

## Dependency Injection

The project uses **plain constructor injection with a composition root**
(`crawler.bootstrap.composition`) — no DI container, and explicitly no
service locator:

- Every service declares its full dependency list in `__init__`. The
  signature *is* the documentation of what the service touches.
- `build_composition_root()` is the single function that assembles the
  graph: load config → configure logging → (in later milestones) construct
  adapters → construct services.
- Nothing reaches into a global registry; there is no global mutable state.
  Two composition roots can coexist in one process (useful for tests).

## Consistent Hashing (ownership layer)

Domain ownership is **computed, not stored**. Every node runs the same ring
over the same membership and independently derives the same answer to "who
owns `example.com`?" — no lookup table, no coordination round trip, no
single point of truth to keep in sync.

### Why consistent hashing rather than modulo

The obvious scheme is `owner = nodes[hash(domain) % len(nodes)]`. It
distributes evenly, but the divisor is the cluster size, so **changing the
cluster size changes almost every assignment**. Going from 5 nodes to 6
remaps roughly 83% of all domains; with 10 nodes it is ~90%. In a crawler
that means nearly the entire frontier is suddenly owned by a different node
on every scale event — mass re-fetching, duplicated work, and cache and
politeness state invalidated cluster-wide.

Consistent hashing places nodes *and* domains in the same circular keyspace
and assigns each domain to the first node clockwise from it. Adding a node
only captures the arc immediately preceding its own positions; every other
arc is untouched. Only ~`1/N` of domains move, and — importantly — they move
*only onto the new node*, never between two existing nodes. Removal is the
mirror image: the departing node's arcs merge into their clockwise
neighbours and nothing else shifts.

| Cluster change | Modulo | Consistent hashing |
|---|---|---|
| 5 → 6 nodes | ~83% of domains move | ~17% (measured: 15.5%) |
| 6 → 5 nodes | ~83% of domains move | ~17% (measured: 15.5%) |
| Who receives moved domains | any node | only the joining node |

`tests/test_hash_ring.py::TestMinimalMovement` asserts both the fraction and
the "only onto the new node" invariant over 10,000 domains.

### Virtual nodes

Hashing each physical node to a *single* ring position produces badly uneven
arcs — with 6 nodes the largest node's load exceeded the smallest by 216% of
fair share in measurement. Each physical node is therefore replicated across
`virtual_nodes_per_node` positions (default **128**, via
`CRAWLER_HASH_RING_VIRTUAL_NODES`), so its total arc is the sum of many
independent samples and converges on its fair share.

| Virtual nodes per node | Load spread (6 nodes, 10k domains) |
|---|---|
| 1 | 215.6% of fair share |
| 128 | 19.6% of fair share |

The trade-off is linear: memory and construction time grow with
`nodes × virtual_nodes`, and lookup cost grows only logarithmically.

### Lookup: binary search, O(log(N·V))

Virtual nodes live in a **single list sorted by ring position**, so lookup
is a `bisect.bisect_left` binary search — never a linear scan. If the search
runs past the end of the list, the index wraps to `0`, which is the ring's
closing arc.

Measured on 10,000 domains: 384 virtual nodes → 1.99 µs/lookup; 1,536
virtual nodes (4×) → 2.22 µs/lookup (+12%). That flatness is the logarithm.

### Collision handling

Two virtual nodes can hash to the same position. This is why ring entries
are **not** stored in a dictionary keyed by position: a dict would silently
discard one of the two, losing a replica and making the result depend on
insertion order.

Instead, entries are ordered by the total key
`(hash_position, node_id, virtual_index)`. Position alone is only a partial
order; extending it with the node identifier and replica index makes the
order **total**, so:

- every colliding replica is retained;
- the winner among entries sharing a position is the lowest
  `(node_id, virtual_index)` — a deterministic rule, not an accident of
  insertion sequence;
- two nodes that added the same members in different orders build byte-identical
  rings.

`TestCollisions` drives this with a hash function that maps *every* key to a
single position — the fully degenerate case — and asserts ownership stays
deterministic and every replica survives.

### Determinism

Ownership must be reproducible across processes and restarts, so the
placement inputs are pinned: keys are encoded UTF-8, the SHA-256 digest is
consumed whole as a big-endian unsigned integer, and virtual node keys are
`"{node_id}#{index}"`. `TestSha256HashFunction::test_matches_known_digest`
pins the digest contract — changing any of these silently reshuffles
ownership cluster-wide, so it should be treated as a wire format.

SHA-256 is chosen for its uniform output distribution, not its cryptographic
strength; `HashFunction` is a Protocol so it can be swapped (for a faster
non-cryptographic digest, say) without touching ring logic.

### Ring visualization (and why it is separated)

`crawler.presentation.status.RingVisualizer` renders a ring as ASCII —
`pretty()` (spaced-out ring walk), `compact()` (one dense line per replica),
`summary()` (aggregate statistics), plus `validate()` and `statistics()`.

**It is deliberately not a method on the ring.** The separation buys several
things that a `ConsistentHashRing.render()` would not:

1. **The ownership algorithm stays free of presentation concerns.** The ring
   answers exactly one question — who owns this domain — and nothing in the
   lookup path exists to make output pretty. Formatting choices (scaling
   positions, eliding long output, column widths) cannot leak into placement
   or resolution.
2. **The input is data, not an object graph.** The visualizer consumes a
   `RingSnapshot` — an immutable core model. It never imports
   `infrastructure.hashing`, so it can render a ring reconstructed from a
   status endpoint, a log line, or a test fixture, with no live ring and no
   hash function in the process. Tests exploit this: most build snapshots by
   hand at exact positions, which pins the arithmetic precisely.
3. **Rendering can churn without risking ownership.** Output format is the
   part most likely to be tweaked. Keeping it in another layer means those
   changes cannot alter a single ownership decision — a golden-file diff is
   the whole blast radius.
4. **It respects the dependency rule.** `presentation` depends on `core`
   only. The visualizer declares `DEFAULT_HASH_SPACE_SIZE` itself rather than
   importing SHA-256's from infrastructure; a test pins the two values
   together so they cannot drift.

Detection is reporting, not enforcement: `validate()` returns
`RingIssue` values for an empty ring, duplicated `(node_id, virtual_index)`
identities, and non-monotonic positions — and never raises. A status surface
must be able to *display* a malformed ring rather than fail while explaining
it, so the renderers surface findings inline instead. Note that replicas
sharing a *position* are legal (the ring orders collisions deliberately) and
are therefore not reported; only duplicate identities are.

Two reported figures are worth defining precisely. **Ring size** counts
*distinct occupied positions*, which drops below the virtual node count
exactly when replicas collide — making it the direct read-out of collision
pressure. **Average spacing** is always `hash_space_size / ring_size`, since
the arcs tile the keyspace; it is reported as the reference that largest and
smallest gap are judged against, which is what actually reveals an uneven
ring.

### Trade-offs accepted

- **Ring rebuild on removal is O(N·V)** — removal filters the sorted list.
  Removals are rare relative to lookups, so the simpler code wins.
- **Not thread-safe** — the crawler drives the ring from a single asyncio
  event loop. Concurrent mutation would need external synchronisation.
- **No weighting** — all nodes get equal replica counts. Heterogeneous
  capacity would be expressed as per-node virtual node counts, which the
  ring does not currently support.
- **No replication factor** — each domain has exactly one owner. Ownership
  hand-off during node failure is the heartbeat milestone's concern.

## The URL execution pipeline

```
URL discovered
      ↓
RoutingService ──normalise──→ canonical URL
      ↓
OwnershipResolver (local ring, no Redis)
      ↓
 ┌────┴─────┐
 │          │
local     remote
 │          │
 ↓          ↓
SchedulerService   ForwardingEnvelope
 ↓                       ↓
LocalFrontier      ForwardingTransport → the owning node's frontier
 ↓
dispatch  →  Fetcher  →  Parser  →  discovered URLs
```

Normalisation runs *first*, so ownership is decided on one canonical form
and two spellings of the same address can never be assigned to different
nodes. The rules — and, just as importantly, the transformations
deliberately **not** applied — are documented in
`crawler/core/normalization.py`.

### Why a local frontier

The frontier is per-node and in-memory, not a shared queue in Redis. That
follows directly from the ownership model: a node only ever crawls domains
it owns, so its queue is private by construction. Nothing else needs to read
it, and making it shared would buy coordination nobody asked for.

The consequences are worth stating plainly:

- **No round trip on the hot path.** Enqueue costs ~2.7 µs and dequeue
  ~1.7 µs against ~100 µs+ for a Redis operation over a network.
- **No contention.** A shared queue would need every node competing on the
  same keys, with the attendant locking or atomic-pop dance.
- **It survives a Redis outage.** A node keeps draining work it already
  holds.

The cost is that queued work is lost if a node dies. That is a deliberate
trade for this milestone: durable, domain-partitioned frontier storage has
its own port (`FrontierRepository`) reserved for a later milestone, and
recovery belongs with failure detection. Note the two are distinct ports on
purpose — `Frontier` is the in-process scheduling queue a node dispatches
from; `FrontierRepository` is the durable shared store.

### Why forwarding envelopes instead of sending

When a URL belongs to another node, `RoutingService` builds an immutable
`ForwardingEnvelope` and returns it. It does not open a connection.

Separating *deciding to forward* from *forwarding* means the routing rules
are exercised without a network: the tests above assert real routing
decisions across a live hash ring with no sockets, no ports, and no
flakiness. It also left the transport genuinely open — and when HTTP was
chosen (see *Cross-node forwarding* below), not one routing decision had to
be revisited: `route()` still returns an envelope, and a separate call
delivers it.

The envelope carries the whole `QueueEntry` rather than a flattened copy of
its fields. That keeps it lossless: the receiving node can enqueue it with
depth, parent, and discovery time intact, and there is no second model to
keep in step with `QueueEntry`. `url` and `priority` are exposed as
properties for callers that only need those.

### Why the scheduler is separate from the fetcher

The scheduler answers exactly one question — *which URL next?* — and the
fetcher answers a different one — *how do I retrieve it?*. Keeping them
apart means:

- Ordering policy is testable exhaustively with no network at all. Every
  priority, ageing, and fairness test in `tests/test_local_frontier.py`
  runs in milliseconds.
- The fetcher can be replaced, parallelised across many workers, or stubbed
  without touching scheduling.
- Politeness lands in the right place. The rate-limiting milestone gates
  *when* a dispatched entry may proceed; it does not change *which* entry is
  chosen. Those are separate concerns and will stay in separate classes.

`SchedulerService.dispatch_next()` returns a `QueueEntry` and stops. That is
the end of the pipeline in this milestone.

### Dispatch eligibility: inspect, decide, consume

Dispatch today is a single question — *which URL next?* — but it is about to
become two:

```
  today                          after politeness

Scheduling                      Scheduling      which URL next?
    ↓                               ↓
Dispatch                        Politeness      may it go now?
                                    ↓
                                Dispatch
```

The two are genuinely different questions. Ordering asks which URL *deserves*
to go next; politeness asks whether its domain *may be contacted* yet. A URL
can win the ordering contest and still have to wait, and when it does it must
stay queued — not be discarded, and not be put back at the wrong position.

That constraint is what shapes the abstraction: the decision has to be made
*before* anything is removed from the frontier. So dispatch runs in three
steps:

1. **Inspect** — `Frontier.peek_candidate()` returns a `DispatchCandidate`
   without removing it.
2. **Decide** — `SchedulerService._decide()` returns a `DispatchDecision`.
3. **Consume** — only an allowed decision calls `dequeue()`.

Today step 2 always allows, so behaviour is identical to dequeueing
directly; the tests in `tests/test_dispatch_abstraction.py` assert exactly
that. The politeness controller replaces step 2 and nothing else — no caller
signature changes, and no ordering logic is touched.

**Why `DispatchCandidate` carries the domain.** Politeness is per-domain, so
every decision needs one. Reading `entry.domain` re-parses and re-validates
the URL each time; the frontier derives it once at inspection instead. On
`QueueEntry` itself `domain` stays a derived property — a stored field would
be redundant state that could drift from the URL.

**Why every decision carries a reason.** Including the allowing ones: a log
line should explain why a URL went out as readily as why it was held back,
and "held back" will soon have several distinct causes.

**One hazard to carry forward.** Steps 1 and 3 are currently separated by no
suspension point — `peek_candidate` and `dequeue` complete synchronously
when awaited, so no other task can interleave and the entry consumed is
necessarily the one inspected. When `_decide` starts awaiting a token-bucket
read, that stops being true, and concurrent dispatchers would need the
inspect-to-consume window closed explicitly. This is noted in the
`SchedulerService` docstring as well, because it is the kind of thing that
is obvious now and invisible in six months.

### Starvation prevention: deterministic ageing

A strict priority queue starves. If `HIGH` work arrives continuously, a
`LOW` URL is never selected — not rarely, *never*. The fix is deterministic
ageing, borrowed from operating-system schedulers: a task's effective
priority improves the longer it waits.

Each entry is scheduled at an **effective** priority:

```
effective = max(HIGH, base_priority - waited_cycles // aging_interval)
```

where `waited_cycles` is the number of dispatches that have happened since
the entry was queued (one dispatch = one scheduling cycle), and
`aging_interval` is configurable via `CRAWLER_FRONTIER_AGING_INTERVAL`
(default 100). Entries are ordered by effective priority, then by arrival
sequence.

With the default interval, a `LOW` entry becomes `NORMAL` after 100
dispatches and `HIGH` after 200. **Once promoted to `HIGH` it wins on
arrival order against every URL queued after it** — which is what closes the
starvation hole, since new `HIGH` arrivals always have a later sequence
number. The wait is therefore bounded by roughly `2 × aging_interval`
dispatches plus whatever was already queued ahead of it, and
`test_starvation_wait_is_bounded_by_two_intervals` asserts exactly that
bound.

Properties worth noting:

- **Deterministic.** No randomness, no weighting, no heuristics. The same
  arrival sequence always produces the same dispatch order — asserted by
  `test_ageing_is_deterministic_across_runs`.
- **Tunable in one direction.** A larger interval means stricter priority
  adherence; a smaller one means stronger fairness. Setting it above the
  workload size reduces the queue to strict priority ordering.
- **Free.** Entries are held in one FIFO deque per base priority. Within a
  deque the head is always the oldest and therefore the most promoted
  member, so choosing the next entry only compares the three heads.
  Selection is O(1) in queue depth, not O(n) — measured at 2.81 µs per
  dequeue under mixed priorities at a depth of 100,000, against 1.66 µs for
  a single priority.

### The politeness engine

Dispatch eligibility is now real. The gate that milestone 4.5 prepared is
filled by `PolitenessController`, and the pipeline is
**Scheduling → Politeness → Dispatch**.

#### Why a token bucket

Politeness means a long-run average request rate per domain, but a rigid
delay between requests is not what a well-behaved client looks like. A real
client arrives at a site, makes a few requests in quick succession, then
settles into a trickle. Three candidate algorithms:

| Approach | Problem |
|---|---|
| Fixed delay between requests | Forbids any burst; a page with 5 assets takes 5× longer than a human's browser would |
| Fixed window counter | Allows 2× the intended rate across a window boundary |
| **Token bucket** | Enforces the average *and* permits a bounded burst |

Tokens accrue continuously at `refill_rate` up to `capacity`; each dispatch
spends one. The average is the refill rate; the burst is the capacity.

Refill is computed **lazily from elapsed time**, not by a background task.
There is no timer, no sweeper, and no polling: a bucket that is never read
costs nothing, and 10,000 idle domains cost 10,000 floats. Measured at 0.7 µs
per eligibility check and flat from 1,000 to 10,000 domains.

#### Why dispatch gating rather than delaying at the fetcher

The gate sits *before* the entry leaves the frontier, not after. That
ordering is the whole design:

- A rate-limited URL **stays queued**. It is not popped and held in a
  sleeping coroutine, not pushed to a side buffer, and not requeued at the
  wrong position. Nothing is in flight that a crash would lose.
- Because it stays queued, the scheduler is free to dispatch a *different*
  domain immediately instead of blocking a worker.
- Ordering and politeness stay separable. The frontier still answers "which
  URL deserves to go next"; the gate answers "may this domain be contacted".
  Neither has to know how the other decides.

#### Why round-robin between eligible domains

Rate limits alone do not guarantee fairness. Consider one domain with a
10,000-URL backlog and another with a single URL, both eligible: strict
frontier order serves the backlog first, and the quiet domain waits behind
all of it.

The scheduler therefore inspects a **bounded window** of candidates
(`CRAWLER_RATE_DISPATCH_LOOKAHEAD`, default 32) rather than only the head,
and among those whose domains are eligible it picks the one whose domain
dispatched **least recently**, ties broken by frontier order. Every dispatch
sends its domain to the back of the rotation.

This is deterministic — no weighting, no randomness, and the same inputs
always produce the same choice. Rotation is tracked by a monotonic dispatch
counter rather than by timestamp, precisely so that two dispatches sharing
an instant (trivially the case under a frozen test clock) still have a total
order.

The trade-off is stated plainly: **priority selects the window, fairness
selects within it.** A `LOW`-priority URL for a never-contacted domain can
beat a `HIGH`-priority URL for a busy one, but only across at most
`lookahead` positions. Widening the window buys more fairness and more
priority inversion; narrowing it does the reverse. A window of 1 reduces the
scheduler to strict priority order.

The window is also what stops a single blocked domain from stalling the
node — with a lookahead of 1, a rate-limited head would deny every dispatch
while eligible work sat directly behind it.

#### Why nothing sleeps

`next_wakeup()` returns the earliest instant at which some blocked domain
becomes dispatchable — from a token bucket's `time_until_next_token()` or a
Retry-After deadline, whichever is sooner. It **computes and returns**. It
does not sleep, own a timer, or schedule a callback.

That keeps the engine synchronous and exactly testable, and leaves the
waiting policy to the caller, which is the only party that knows whether it
has other work to do. One subtlety matters here: the computed wait is rounded
**up** to whole microseconds, the resolution a `datetime` can represent.
Returning the exact quotient would let a caller wait the stated duration,
wake a fraction of a token short, and spin — reintroducing the busy-wait the
method exists to prevent.

#### Retry-After outranks tokens

An explicit `Retry-After` deadline denies dispatch **regardless of available
tokens**. A full bucket is not permission to ignore a site that asked to be
left alone. Deadlines expire on their own and are cleared lazily; a deadline
already in the past is recorded as no deadline, so a stale header cannot
wedge a domain permanently.

#### Rate policy: deciding versus enforcing

Two questions hide inside "rate limiting", and they belong to different
components:

| Question | Answered by |
|---|---|
| *How fast should this domain be crawled?* | `RatePolicy` |
| *How is that rate enforced?* | `TokenBucket`, inside `PolitenessController` |

The controller no longer reads `CRAWLER_RATE_DEFAULT_RPS` itself; it asks
`RatePolicy.current_rate(domain)` when it first sees a domain. The only
implementation is `ConstantRatePolicy`, which returns the configured rate for
every domain — exactly the previous behaviour, now expressed as a policy
rather than assumed.

Note what stayed behind: **burst capacity is not a policy concern.** The
policy answers "how fast", which the bucket's refill rate expresses.
Capacity describes how bursty the enforcement mechanism is willing to be, and
remains configuration.

`RatePolicy.update_rate(domain, feedback)` is the reporting side.
`RateFeedback` carries a `RateOutcome` — success, throttled, server error,
timeout, client error — chosen by what each says about *load* rather than by
status code: a `404` and a `200` both mean the site is coping, while a `503`
and a timeout both mean it is not. `CLIENT_ERROR` exists precisely so a wave
of 404s is not mistaken for overload.

Feedback deliberately carries no domain of its own, since the policy receives
the domain alongside it; duplicating it would create two fields that could
disagree.

#### How the adaptive (AIMD) controller will fit

Nothing about *choosing* rates happens yet — the constant policy ignores
every observation, which is its contract rather than an omission. Adaptive
control replaces that one class, and the seams it needs already exist:

| Seam | Purpose |
|---|---|
| `RatePolicy` | Where AIMD lives. It observes outcomes via `update_rate` and answers `current_rate` — additive increase on sustained success, multiplicative decrease on throttling or errors. |
| `PolitenessController.record_feedback(...)` | Passes an observation to the policy and re-syncs the bucket if the rate moved. Already wired; with the constant policy it is a no-op. |
| `TokenBucket.set_refill_rate(...)` | Credits elapsed time at the *old* rate before switching, so retuning never retroactively reprices time already served and the existing balance survives. |
| `register_retry_after(...)` | The "back off hard" path, independent of any rate. |

Nothing else changes. The gate, the frontier, the scheduler, and the
round-robin consume whatever rate the bucket currently holds and have no
opinion about how it was chosen. `PolitenessController.set_rate` remains as a
manual operational override that bypasses the policy.

### Backpressure

The frontier is bounded (`CRAWLER_FRONTIER_MAX_SIZE`, default 100,000) and
raises `FrontierFullError` when full. It never evicts to make room and never
silently drops a URL: dropping would lose crawl coverage with no trace of
what went missing, so the caller is told and decides whether to shed load,
wait, or fail. `SchedulerService` and `RoutingService` both let the error
propagate rather than absorbing it.

### Metrics

`FrontierSnapshot` is an immutable view: depth, per-priority counts, oldest
and newest entry age, and capacity. Ages are measured from *enqueue* rather
than discovery, because queue latency is the operational signal worth
watching. Taking a snapshot is O(1) in depth — 8 µs at a depth of 100,000 —
so it is safe to poll.

## The HTTP fetching layer

The end of the pipeline: `SchedulerService.dispatch_next()` hands out a
`QueueEntry`, and `AiohttpFetcher` turns it into a `FetchResult`. It
downloads bytes. It does not interpret them.

### Why the fetcher returns bytes

Handing back `bytes` rather than `str` is a boundary, not an oversight.
Deciding a page's character encoding needs several sources that disagree
often: the `Content-Type` charset, a `<meta charset>` inside the document,
a byte-order mark, and — when those are absent or wrong, which is common —
a statistical guess. All of that requires *reading the document*, which is
parsing.

If the fetcher decoded, it would have to make that judgement with only the
header available, and a wrong guess is unrecoverable: the original bytes are
gone. Returning bytes keeps the fetcher honest about what actually arrived
and leaves the decision to the component that can see the evidence.

### Request context versus result

The fetcher takes a `FetchContext`, not a bare `QueueEntry`. The two models
answer different questions:

| | Describes | Exists |
|---|---|---|
| `FetchContext` | What was asked for, and under what circumstances | Before the request, and after one that produced nothing |
| `FetchResult` | What came back | Only on a completed response |

A context outlives an attempt that yields no result — a timeout, a refused
connection — which is precisely when its metadata is most wanted. Folding
`request_id` or `attempt_number` into the result would lose them in exactly
those cases.

It carries the work item plus `request_id`, `attempt_number`, `scheduled_at`,
and `dispatch_started_at`. The two timestamps are separate on purpose:
`scheduled_at` is fixed when the scheduler selects the entry, while
`dispatch_started_at` moves per attempt, so together they give both the work
item's total age and this attempt's age. Today they are always equal —
nothing retries — and `attempt_number` is always `1`.

The shape also keeps the signature stable. Retries, deadlines, and trace
identifiers extend the context rather than growing `fetch()`'s parameter
list, so the `Fetcher` port stops changing once callers pass a context.

### The parsing layer

`BeautifulSoupParser` turns a `FetchResult` into a `ParseResult`: discovered
URLs, title, canonical URL, robots directives, and the encoding actually
used. It extracts; it decides nothing.

#### Why raw bytes are preserved as far as the parser

The fetcher hands over bytes precisely so this component can answer the
encoding question with all the evidence in hand. Encoding is declared in
several places that routinely disagree, and the parser consults them in
order of how much the crawler trusts them:

| Order | Source | Why it ranks there |
|---|---|---|
| 1 | `Content-Type` charset | The server's explicit statement about what it sent |
| 2 | `<meta charset>` | The document's own statement — needs the bytes, which is why decoding cannot happen earlier |
| 3 | Byte-order mark | Unambiguous when present, but frequently absent |
| 4 | UTF-8 | The overwhelmingly common default |

Had the fetcher decoded, only source 1 would have been available, and a
wrong guess is unrecoverable — the original bytes are gone.

A name Python cannot look up is skipped rather than trusted, so a typo in a
header does not stop a page being read. **Decoding failures are never passed
over in silence**: the detected encoding is tried strictly, then UTF-8
strictly, and only then are undecodable bytes replaced — with a warning
naming the encoding and counting the replacements, so a systematically
mis-declared site is visible rather than quietly producing damaged text.

One subtlety: a byte-order mark survives decoding whenever the *header* chose
the encoding, since `utf-8` keeps the mark where `utf-8-sig` would consume
it. Left in place it becomes a stray character before the first tag and
upsets tag matching, so it is stripped from the decoded text regardless of
which source won.

#### Why URL normalisation is reused, not reimplemented

Extracted links are resolved to absolute form and then passed through
`crawler.core.normalization.normalize_url` — the same function
`RoutingService` uses. This is not tidiness; it is a correctness
requirement.

Ownership is `hash(domain) → node`. If the parser normalised even slightly
differently from the router, the same page reached by two paths would
produce two identities, hash to two positions, and be crawled by two nodes —
each believing it owned the domain. A second normaliser would not fail
loudly; it would drift, and the symptom would be duplicate crawling that
looks like a hashing bug.

There is exactly one normaliser, and `TestNormalisationIsReused` asserts the
parser's output matches the canonical form.

#### Why canonical URLs are extracted but not acted upon

`<link rel="canonical">` is recorded in `ParseResult.canonical_url` and does
**not** replace `source_url`. Honouring it is a crawl decision with real
consequences — a mistaken or hostile canonical could redirect crawl budget
to another site entirely, or collapse a whole section of pages into one —
and it needs context the parser does not have: whether the target is
same-origin, whether it has already been crawled, whether it is owned by
this node.

The same reasoning covers `<meta name="robots">`. The parser records
`noindex` and `nofollow`; it does not suppress extraction because a page
asked it to. `test_directives_are_recorded_not_obeyed` pins that: a page
declaring `nofollow` still yields its links, and what to do about the
declaration is a later milestone's decision on later milestones' terms.

#### Extraction rules

Only `<a href>` is read — images, scripts, and stylesheets are resources, not
crawlable pages. Skipped: empty hrefs, fragment-only links (`#section`,
which address the same document), and the `javascript:`, `mailto:`, `tel:`,
`data:`, and `file:` schemes. Anything surviving that must still satisfy the
`URL` value object, so non-web schemes are dropped at the boundary rather
than by a second list.

**Duplicates are preserved.** Collapsing them is deduplication, and it must
work *across* pages, not merely within one; doing a partial job here would
leave the real mechanism looking redundant while catching only the easy
cases. See *Distributed deduplication* below for why the parser must not
reach the filter itself.

**`<base href>` is honoured** where present, resolved against the document
URL if itself relative. This goes slightly beyond "resolve against
`final_url`", and deliberately: the tag exists to change the resolution base,
and ignoring it yields confidently wrong URLs on every page that declares
one.

#### Cost

Measured with the standard library's `html.parser` backend on 50-link pages:
~3.2 ms per page, ~300 pages/s, ~15,500 links/s, and flat from 100 to 1,000
pages. The backend is a constructor argument, so `lxml` can be selected where
it is installed; the default avoids a compiled dependency.

### Why the parser is a separate milestone

Fetching and parsing fail in unrelated ways and scale differently. Fetching
is I/O-bound, waits on other people's servers, and fails through timeouts and
connection resets. Parsing is CPU-bound, depends only on the bytes in hand,
and fails through malformed markup.

Splitting them means parsing can be tested on fixture bytes with no network
at all, the fetcher can be tested against a local server with no HTML
knowledge, and — because parsing is CPU-bound — it can later be moved to an
executor without touching the fetcher. Note that the `Parser` port is
already synchronous while `Fetcher` is async, which is the same distinction
expressed in the type signatures.

### Statuses are answers, not failures

A `404` and a `500` are returned as `FetchResult` values, not raised. The
server answered; the crawler needs to record what it said. Only the
*absence* of a response raises:

| Condition | Outcome |
|---|---|
| Any HTTP status | `FetchResult` |
| Connect/read/total timeout | `FetchTimeoutError` |
| Redirect limit exceeded | `TooManyRedirectsError` |
| Body over the size cap | `ResponseTooLargeError` |
| Connection refused, DNS failure, protocol error | `NetworkError` |

`aiohttp` is configured with `raise_for_status=False` precisely so a status
never becomes an exception.

### Why networking exceptions are translated

No `aiohttp` exception escapes `infrastructure/http`. Everything surfaces as
`NetworkError` or one of its subclasses, with the original chained as
`__cause__` so the stack is still available.

This is what makes the `Fetcher` port genuinely swappable. If application
code caught `aiohttp.ClientError`, the port would be a fiction — swapping
the client would break every call site, and the dependency on aiohttp would
have leaked upward through the exception type rather than the interface. The
same rule the Redis layer follows, for the same reason.

**Cancellation is deliberately not translated.** `asyncio.CancelledError`
inherits from `BaseException`, not `Exception`, and the `except` clauses name
concrete client errors, so a cancelled fetch unwinds untouched instead of
being logged as a failure and swallowed. A crawler that swallows cancellation
cannot be shut down.

### Why connection pooling matters

A crawler sends many requests to the same host in sequence — that is what
politeness *makes* it do. Without a pool, each one pays a fresh TCP
handshake, and on HTTPS a fresh TLS negotiation too.

Measured against a local server, where there is no network latency to hide
the cost:

| | Result |
|---|---|
| First fetch (cold) vs second (warm) | 1.61 ms → 0.54 ms |
| 200 requests, pooled vs fresh connection each | 85 ms → 250 ms (**2.9× slower**) |

Over a real network the gap is far larger, because a handshake costs a round
trip rather than a loopback hop.

One `ClientSession` is owned per process by `HttpSessionProvider`, created at
the composition root and closed on shutdown — no module-level session and no
global state, so two providers can coexist, which the tests rely on. The pool
is capped twice: `max_connections` overall and a much smaller
`max_connections_per_host`, so one slow host cannot consume the whole pool.

### Bounded bodies

Responses are streamed in chunks and abandoned the moment they exceed
`CRAWLER_HTTP_MAX_RESPONSE_BYTES`, rather than buffered to completion and
then rejected. The cap is measured *after* decompression, since that is what
occupies memory — a small gzip stream can expand enormously, and a crawler
that reads unbounded bodies from arbitrary servers is a memory bomb.

### A note on redirect limits

`aiohttp` raises once the redirect count *reaches* its `max_redirects`
argument, so its parameter is one more than the number it will actually
follow. The fetcher adds one when passing it through, so the configured
value means what it says: with `max_redirects=5`, a five-hop chain succeeds
and a six-hop chain raises. `tests/test_fetcher.py` pins both sides of that
boundary.

## Cross-node forwarding

Until now a URL belonging to another node was packaged and returned. The
envelope is now delivered. This is the milestone that makes the cluster a
cluster: several nodes cooperating on one crawl rather than several crawlers
sharing a hash function.

```
node A                                          node B
──────                                          ──────
RoutingService
   │  owner = node B
   ▼
ForwardingEnvelope
   │
   ▼
ForwardingService.forward()
   │
   ▼
ForwardingTransport ─── port ───┐
   │                            │
ForwardingClient                │  POST /enqueue
   └── EnvelopeSerializer ──────┴──────────────▶ ForwardingServer
                                                    │
                                                 decode
                                                    │
                                                    ▼
                                          ForwardingService.accept()
                                                    │
                                            EnvelopeRegistry
                                              (seen before?)
                                                    │ no
                                                    ▼
                                               LocalFrontier
```

Nothing above `infrastructure` names HTTP. `RoutingService` is unchanged
except that it now stamps the envelope's identity and creation time; it
still opens no connection and knows nothing about a transport.

### Why forwarding transports envelopes rather than URLs

The obvious protocol would be "POST a URL to the node that owns it". The
envelope is sent instead, whole, because a URL on its own is not the work
item — it is one field of it.

A `QueueEntry` carries depth, discovery time, priority, and the parent page
it was found on. Those are not decoration: depth bounds the crawl, priority
orders the frontier, and the parent is what makes a crawl reconstructible.
Sending only the URL would mean the receiving node inventing values for all
of them — depth 0, priority `NORMAL`, discovered *now* — and a URL forwarded
at depth 5 would re-enter the cluster as a seed, defeating `max_depth`
entirely on every cross-node hop.

So the envelope is the unit, and it carries the `QueueEntry` intact rather
than a flattened copy. That keeps the receiving node's job trivial — enqueue
what arrived — and means there is exactly one work-item model, not one for
local queuing and a lossy second one for the wire.

The envelope adds three things the entry does not have, all of them
transport concerns:

| Field | Why it is on the envelope and not the entry |
|---|---|
| `envelope_id` | Identifies *this delivery*. A `QueueEntry` has no identity because it never needed one; a thing that can be retransmitted does. |
| `destination_node` | The answer routing computed. The entry does not know where it is going, and should not. |
| `created_at` | When it was addressed, which is distinct from when the URL was discovered. The gap between them *is* forwarding latency. |

### Why ownership is still computed locally

Forwarding changes nothing about how ownership is decided. `RoutingService`
resolves the owner from the in-memory ring exactly as before — ~2 µs of
local arithmetic, no Redis, no peer — and the transport is handed the
conclusion.

This is the same rule the Redis layer follows, applied to the network:
**facts are shared, conclusions are computed.** Membership is a fact and
lives in Redis. "Who owns `example.com`" is a pure function of that
membership, so it is derived wherever it is needed and stored nowhere.

Adding a network hop to that decision would undo the property that makes it
cheap. Ownership is asked per URL; a peer round trip would put a millisecond
in front of a microsecond on the hottest path in the crawler, and would make
routing fail when a peer is merely slow — for URLs that node has nothing to
do with.

### Why the networking layer never computes ownership

The receiver could recompute ownership on arrival and reject anything it
decides it does not own. It deliberately does not. It checks one thing: that
the envelope names *this* node.

The difference matters because the ring is only identical across nodes while
membership is. During a scale event it briefly is not, and the two designs
behave very differently in that window:

| | Checking the address (what this does) | Recomputing ownership |
|---|---|---|
| Sender and receiver agree | Accepted | Accepted |
| Receiver's ring is momentarily stale | Accepted, crawled once | **Rejected**, and the sender's ring still says it belongs here — so it is sent again, rejected again |
| Envelope genuinely misdirected | Rejected with `409`, permanent | Rejected |

The second row is the problem: two nodes each holding a defensible answer,
disagreeing, and turning a routine membership change into work bouncing
between them until the rings converge. The failure would look like a
networking fault while being a consistency fault.

One question, one authority. The sender's ring decides, the receiver's
address check catches genuine misdelivery (a stale peer address in
configuration, most likely), and the answer to a misdirected envelope is a
permanent `409` — deliberately in the never-retry set, because redelivering
it to the same peer cannot produce a different result.

It follows that the networking layer holds no ring, no resolver, and no hash
function. `PeerDirectory` maps a node id to a *URL*, which is a different
question — where a node is, rather than what it owns. Keeping them apart is
why a node can move to a new host without a single domain changing hands.

### Why transport idempotency is separate from crawl deduplication

A sender times out. It cannot distinguish "the envelope never arrived" from
"it arrived and the acknowledgement was lost" — those look identical from
outside, and they want opposite responses. Retrying is right for the first
and duplicates work in the second.

The receiver therefore keeps a bounded set of envelope ids it has already
admitted, and an envelope whose id it recognises is acknowledged without
being queued again. That makes retrying safe, which is what makes the
timeout survivable.

This is emphatically **not** the Bloom filter, and merging them would be
wrong in both directions:

| | `EnvelopeRegistry` | Crawl deduplication (Bloom, later) |
|---|---|---|
| Key | Envelope id — one delivery | URL — one page |
| Question | "Did I already admit this exact delivery?" | "Has this page ever been crawled, by anyone?" |
| Scope | One node, seconds | Whole cluster, the entire crawl |
| Storage | Bounded memory, forgetful by design | Shared, sized for the whole crawl |
| False positives | Would silently discard real work — unacceptable | Accepted by design, at a tuned rate |

A Bloom filter's false positives are harmless when the answer is "this page
was already seen", and actively destructive when the answer is "this
delivery was already handled" — the second would drop a distinct piece of
forwarded work with no trace. And routing every arriving envelope through a
shared store would put a network round trip in front of the check that
exists to make the network safe.

The consequence is worth stating plainly: **two independent discoveries of
the same URL are two envelopes with two ids, and both are admitted.**
Recognising them as one page is the Bloom filter's job, at its own layer.
Transport idempotency only ever collapses redeliveries of one envelope.

**Why a bounded in-memory cache is sufficient.** The window that has to be
covered is the sender's retry budget — a few attempts over at most a few
seconds of backoff. Nothing redelivers an envelope after that, so anything
older can be forgotten. The memory requirement is therefore a function of
*throughput over seconds*, not of crawl size: the default of 10,000 ids
covers seconds of forwarding at any rate this crawler reaches. A duplicate
that somehow arrives after eviction is enqueued again, costing one redundant
fetch — never a lost URL, never a corrupted queue. That is the cost of the
bound, and it is bounded too.

Recency is refreshed on a repeat sighting rather than left to age out: a
sender still retrying is the strongest available evidence that this is
exactly the id worth keeping.

**Recording an id is a claim, and a failed claim is withdrawn.** The id is
registered *before* the entry is enqueued, because checking and recording
have to be one step or two concurrent redeliveries could both observe "not
seen". But recording it asserts that this node took responsibility for the
envelope, and if the frontier then refuses it — a full frontier answers
`503` — that assertion is false. The registry is therefore rolled back on a
failed admission. Without that, the sequence is a silent data loss: refused
with `503`, sender retries, receiver recognises the id, answers `202
duplicate` for work it never queued, and the URL is gone. Both halves are
pinned by tests that fail if the rollback is removed.

### One endpoint, and statuses that mean something

The server exposes `POST /enqueue` and nothing else. Every outcome is an
HTTP status chosen so the sender's retry policy does the right thing without
parsing a message:

| Status | Meaning | Sender |
|---|---|---|
| `202 Accepted` | Queued, or already queued | Done |
| `400 Bad Request` | Not a valid envelope | Permanent failure |
| `409 Conflict` | Addressed to a different node | Permanent failure |
| `413 Too Large` | Over the configured body cap | Permanent failure |
| `503 Unavailable` | Frontier is full | Retried with backoff |

`202` rather than `200` or `201`: the node has taken responsibility for the
URL but has not crawled it. Accepted is precisely what happened.

A duplicate answers `202` as well, with `"status": "duplicate"` in the body.
This is load-bearing — answering `409` would make a *successful* delivery
look like a failure and provoke retries of an envelope that is already
queued.

`503` for a full frontier is the interesting one. Backpressure is not a
failure: the node is healthy and simply full. Putting it in the retryable
set means the envelope waits in the sender's memory and is delivered when
there is room, rather than being dropped by a receiver that could not hold
it. The frontier's existing refusal to silently discard a URL now extends
across the network.

### What is retried, and what is never

Retrying is decided by the *exception type*, not by a predicate over status
codes that a caller could forget to consult:

```
NetworkError
 └── ForwardingError                  (base; also: no address configured)
      ├── ForwardingUnavailableError  ← the only thing retried
      │    └── ForwardingTimeoutError
      ├── EnvelopeRejectedError       (the peer said no, permanently)
      └── EnvelopeFormatError         (the bytes are not an envelope)
```

`400`, `404`, and `409` are never retried: the payload will not parse, the
peer has no enqueue endpoint, or the envelope is addressed elsewhere.
Repeating the request cannot change any of those answers, and retrying only
delays the error while consuming the receiver's capacity. A status the
crawler does not recognise is also treated as permanent — retrying an
unknown answer is a guess, and the safe guess is to stop and say so.

A missing peer address is likewise permanent. It is a deployment gap, and
turning it into three backed-off attempts would convert a clear
configuration error into a slower, vaguer one.

The retry *policy* is the existing `RetryPolicy` — the same attempt bounds,
exponential backoff, and full jitter the Redis layer uses, imported rather
than restated so there is one backoff schedule in the codebase rather than
two that can drift. What is not shared is the loop around it, because a
retry loop is defined by the exceptions it catches and the error it finally
raises; the Redis loop catches `RedisError` and raises `PersistenceError`,
and letting a persistence exception escape the forwarding path would defeat
the point of translating transport errors at all.

Full jitter matters more here than it does for Redis. Nodes fail together
and recover together, and a cluster that retried in lockstep would deliver
its entire backlog to a just-restarted peer simultaneously.

### Serialization

Envelopes travel as the same versioned JSON the coordination store uses:
compact, sorted keys, a `v` field on every payload, readers that reject
versions they do not recognise, and timestamps that must be timezone-aware
to be encoded at all. The schema version is imported from the persistence
codec rather than restated, so a cluster speaks one payload version whether
bytes are being stored or transmitted — and a mixed-version cluster is
detectable from a single number.

JSON rather than pickle, for the same reason as the store, only more so:
these bytes arrive from another machine over a socket and must never be able
to execute code on load. Every field is validated before a model is
constructed, and the value objects validate again on construction — a
payload from a peer is untrusted input, and may be truncated, from a newer
release, or not an envelope at all.

What differs from the store's codec is the exception raised. A malformed
envelope is a transport fault that the receiver has to answer with a status
code; raising `PersistenceError` would have the enqueue endpoint reporting a
database problem for a bad request, on a path that touches no store.

### Ports and error translation

Two ports were added, and both are deliberately silent about transport:

| Port | Boundary |
|---|---|
| `ForwardingTransport` | Carrying an envelope to its owning node |
| `EnvelopeRegistry` | Remembering deliveries already admitted |

**What crosses the port is the acknowledgement, not the exchange.**
`ForwardingTransport.send` returns a `ForwardingResult` — accepted,
duplicate, destination, attempts, latency, payload size — and nothing about
how the envelope travelled. The client's own record of the exchange is a
`ForwardingReceipt`, which stays in `infrastructure/network`.

The split exists so the two can evolve apart. A receipt is written for the
transport and for whoever reads its logs during an incident, so it keeps the
envelope id and is free to grow transport-shaped fields — a status code, a
response header, which peer address answered — none of which the application
should ever have a name for. A result is written for the application, which
already holds the envelope and would gain only a second copy of its identity
that could disagree with the first.

The rule that decides which fields cross: **a result carries what the caller
cannot already know.** The envelope id it can (it holds the envelope), so
that stays behind. The payload size it cannot — only the transport knows
what its own encoding weighed — so that crosses, and `EnvelopeSent` can
report bytes without the application ever learning that the encoding is
JSON. `accepted` is always `True` today, because every other outcome raises;
it is stated rather than implied so a caller reads an answer instead of
inferring one from the absence of an exception, and so a transport that some
day reports refusal without raising has somewhere to say so.

`EnvelopeRegistry` is **synchronous**, unlike every repository port. That is
the whole point: transport idempotency must not put a network round trip in
front of each arriving envelope. Its `register` both checks and records in
one call, because splitting it into a query and an update would let two
envelopes arriving concurrently both observe "not seen" before either
recorded itself — exactly the double-enqueue it exists to prevent.

No `aiohttp` exception and no HTTP status escapes `infrastructure/network`,
the same rule the Redis and fetching layers follow, for the same reason: if
application code caught `aiohttp.ClientError`, the port would be a fiction
and swapping HTTP for a queue would break every call site. And as in the
fetcher, `asyncio.CancelledError` is **not** translated — it is a
`BaseException` and the `except` clauses name concrete client errors, so a
cancelled forward unwinds rather than being logged as a failure and
swallowed.

### Connection pooling and lifecycle

One `ClientSession` is shared across every peer. Forwarding is exactly the
workload pooling exists for — repeated small requests to a fixed, small set
of hosts — so without a pool each envelope would pay a fresh TCP handshake
to a node it just spoke to.

The client and server are built lazily at the composition root and closed in
a deliberate order: **server first, then client.** A node should finish
answering the envelopes already in flight before it gives up the ability to
say so, and closing the outbound pool first would leave those handlers
unable to complete.

### Measured cost

Two nodes on loopback, so these are serialization and request-handling
costs rather than anyone's network:

| | Result |
|---|---|
| Encode / decode one envelope | 6.9 µs / 10.9 µs, ~299 bytes on the wire |
| 1,000 forwarded, sequential | 0.38 ms each, ~2,600 envelopes/s |
| 1,000 forwarded, 64 concurrent | 299 ms wall, ~3,350 envelopes/s |
| 10,000 forwarded, 64 concurrent | 2.76 s wall, ~3,620 envelopes/s |
| 1,000 duplicates | 0.39 ms each, none re-enqueued |

Throughput holds flat from 1,000 to 10,000 envelopes, which is the property
worth having: the receiver's duplicate check is a dictionary lookup and the
frontier insert is O(1), so neither degrades with volume. A duplicate costs
the same as a first delivery and skips the frontier entirely, so a retry
storm takes the cheap path.

## Distributed deduplication

This is the milestone that makes the crawl loop terminate. Parsing produces
links; most of them point at pages the cluster has already fetched, and a
crawler that follows them all revisits the same pages forever. Deduplication
answers one question — *has this URL already been discovered?* — and answers
it once for the whole cluster.

```
discovered URL
      │
      ▼
DeduplicationService ── normalise ──▶ canonical URL
      │
      ▼
BloomRepository (port)  ── check_and_add ──▶ already_seen: bool
      │
      ▼
RedisBloomRepository
      │
      ├── URLFingerprinter ──▶ URLFingerprint (SHA-256)
      │                              │
      │                              ▼
      ├── BloomFilter ──────▶ k bit positions
      │
      ▼
 MULTI ─ GETBIT×k ─ SETBIT×k ─ EXEC     (one shared Redis bit array)
```

The service answers *new* or *not new*. It does not schedule, route, rank, or
decide anything about depth — those belong to the scheduler, the router, and
the crawl policy respectively. Keeping it to one question is what makes it
safe to put in front of every discovered link.

### Why the filter is probabilistic

The obvious implementation is a set of seen URLs. At ten million pages that
is gigabytes of strings, shared across every node and consulted on every
link. The same set as a Bloom filter sized for a 0.1% error rate is **17 MiB**
— measured at 9.6 bits per URL, independent of how long the URLs are, against
~83 MiB for the naive set at one million URLs: a **72× reduction**.

That compression is not free. The filter cannot enumerate what it holds, and
it cannot always answer correctly. What makes it acceptable is *which*
direction it can be wrong in:

| | Possible? | Consequence |
|---|---|---|
| **False positive** — a new URL reported as seen | Yes, at the configured rate | One page is not crawled |
| **False negative** — a seen URL reported as new | **No, ever** | — |

Bits are only ever set, never cleared, so every bit a recorded URL set is
still set when it is next asked about. The uncertainty is spent entirely on
the harmless side, and that asymmetry is the whole argument. A crawler that
occasionally skips a page is doing its job very slightly less completely; a
crawler that re-queues pages it has already fetched does not finish.

The rate is a dial, not a fact of nature. It is configuration
(`CRAWLER_BLOOM_FALSE_POSITIVE_RATE`), and it is paid for in memory.

### The sizing equations

For *n* expected elements and target false-positive probability *p*:

```
m = ceil( -n * ln(p) / (ln 2)^2 )        bit array size
k = round( (m / n) * ln 2 )              hash count
```

*m* minimises memory subject to the error target; *k* minimises the error for
a given *m*. The optimum *k* is the value that leaves the array almost exactly
half full at *n* insertions — more hashes set more bits and fill it faster,
fewer leave the array underused, and the balance point is where an additional
bit is as likely to help as to hurt. `test_optimal_k_leaves_the_array_about_
half_full_at_capacity` asserts that property rather than assuming it.

Given observed occupancy *X*, the same model inverts to report state:

```
fill        = X / m
p_current   = fill ** k
n_estimated = -(m / k) * ln(1 - fill)
```

`n_estimated` is an inference, not a counter. Keeping a separate count of
insertions would create a second source of truth that could disagree with the
bits, and the bits are what decide every answer — the same reasoning that
keeps domain ownership computed rather than stored. Measured at one million
insertions it reported 999,953: an error of 0.005%.

**Measured against the model.** One million URLs into a filter sized for one
million at 1%: fill 0.518 (the predicted half), measured false-positive rate
**0.00956** against a predicted 0.01004 and a target of 0.01.

### Why check-and-add must be atomic

The unsafe version is two calls:

```
if not await bloom.contains(url):      # ← node A and node B both reach here
    await bloom.add(url)               # ← both write, both crawl
    await schedule(url)
```

This is not a rare interleaving. It is the *expected* one under the load a
crawler generates: many nodes, many concurrent workers, and popular URLs
linked from nearly every page on a site. Both nodes read all-zero, both
write, both crawl. Deduplication would look correct in a single-threaded test
and fail in production — the worst available failure mode, because the
symptom is a slow duplication of work rather than an error anyone sees.

So the port offers exactly one mutating operation, and the unsafe
decomposition is not reachable:

```python
class BloomRepository(Protocol):
    async def check_and_add(self, url: URL) -> bool: ...
    async def snapshot(self) -> BloomSnapshot: ...
```

There is deliberately no `contains` and no `add`.
`test_the_port_offers_no_unsafe_decomposition` asserts the port's method set
exactly, so a future milestone cannot quietly add the convenience back.

**How the atomicity is obtained.** The *k* `GETBIT` reads and *k* `SETBIT`
writes run inside one `MULTI`/`EXEC` transaction. Redis executes a
transaction without interleaving another client's commands, so the reads
observe the state at the start of the block and the writes land at the end,
with nothing in between. Two nodes discovering the same URL at the same
instant see exactly one "not seen" between them —
`test_concurrent_callers_across_repositories_see_one_acceptance` drives fifty
concurrent calls across four repositories and asserts exactly one acceptance.

A transaction rather than a Lua script, deliberately. Both are atomic, but
`MULTI`/`EXEC` needs no script loading, no `NOSCRIPT` recovery after a
failover, and no Lua interpreter in the test backend — so identical semantics
run against a real server and against `fakeredis`.

### Why the parser never touches the filter

The parser extracts links and records duplicates *deliberately*; the
deduplication milestone is where they are collapsed. Wiring the filter into
the parser would be the obvious shortcut and is wrong three times over:

1. **It would put a network round trip inside parsing.** Parsing is CPU-bound
   and can move to an executor; a Redis call inside it makes that impossible
   and couples parse latency to store latency.
2. **It would make both untestable apart.** Parser tests run on fixture bytes
   with no I/O at all. Filter tests run at a million insertions with no HTML.
   Neither is possible if one calls the other.
3. **It would conflate two decisions.** "What does this page link to?" is a
   fact about the document. "Is this link new?" is a fact about the crawl.
   The first is the same answer on every node forever; the second changes the
   instant any node records the URL.

So the parser returns everything it finds, including repeats, and
`DeduplicationService` collapses them — by the same filter that spans the
whole crawl, so a link repeated *across* pages is caught just as a link
repeated within one is. `TestParserIndependence` asserts the parser's source
references neither the filter nor the service.

### Transport idempotency versus crawl deduplication

The cluster now has two mechanisms that both prevent doing something twice,
and they are not the same mechanism. Confusing them would break both.

| | `EnvelopeRegistry` (milestone 8) | `BloomRepository` (this milestone) |
|---|---|---|
| Question | "Did I already admit this *delivery*?" | "Has this *page* ever been discovered?" |
| Key | `EnvelopeID` — a transmission | `URLFingerprint` — an address |
| Scope | One node, seconds | Whole cluster, the entire crawl |
| Storage | Bounded in-memory LRU, forgetful by design | Shared Redis bit array, permanent |
| Exactness | Exact — an id either was admitted or was not | Probabilistic, one-sided |
| False positive | Would silently discard real forwarded work — unacceptable | Accepted by design at a tuned rate |

The clearest way to see the difference: **two independent discoveries of the
same URL are two envelopes with two envelope ids, and the transport admits
both.** They are not redeliveries — nothing was retried — so transport
idempotency has no opinion about them. It is the Bloom filter that recognises
them as one page, at its own layer, on its own key.

And the inverse: a retried envelope carries one URL that may be entirely new.
Transport idempotency suppresses the duplicate *delivery*; the Bloom filter
would have accepted the URL exactly once regardless.

Merging them would be wrong in both directions. A Bloom filter's false
positives are harmless for a URL already crawled and destructive for a
distinct piece of forwarded work. And routing every arriving envelope through
a shared store would put a network round trip in front of a check that exists
to make the network safe.

### The URL fingerprint

The filter stores fingerprints, not URLs. `URLFingerprint` is a value object
in `core` — the same treatment `NodeID`, `EnvelopeID`, and `DomainName` get —
holding a fixed-width digest of a canonical URL.

Naming it buys one specific thing. The digest is a **wire format**: every node
must derive the same bits for the same URL, and changing the algorithm
invalidates every bit already recorded cluster-wide. Routing the whole
crawler through one type means moving to MurmurHash3, xxHash, or a wider
digest is a change in one class — `Sha256UrlFingerprinter` — with one set of
tests, rather than an edit to every component that happened to call `hashlib`
on a URL.

**Why it is not the ring's `HashFunction`.** Both compute SHA-256, and wiring
one to the other is tempting. They answer different questions and must be
free to diverge: `HashFunction` produces a *ring position* and needs only a
uniform spread; `URLFingerprinter` produces an *identity* fed into a filter
that may already hold billions of URLs. Both are wire formats, but they
invalidate different state — swapping the ring's digest for a faster
non-cryptographic one is a reasonable thing to want, and it must not silently
reset every bit in the seen-URL filter as a side effect. The fingerprinter
*uses* a `HashFunction` (so there is no duplicated hashing logic), but the
coupling is an injected argument the composition root chooses, never
implicit.

**Double hashing.** *k* bit positions come from one digest via
`g_i(x) = h1(x) + i * h2(x) (mod m)`, where `h1` and `h2` are the digest's two
halves. Kirsch and Mitzenmacher showed this carries no asymptotic penalty in
false-positive rate, and it turns *k* hash computations per URL into one:
measured at 1.05 µs to fingerprint and 1.45 µs to place seven positions, so
placement costs less than the single hash it replaces seven of. `h2` is
forced odd, which rules out a zero step stacking all *k* positions on one bit.

### The verdict is a result, not a boolean

`DeduplicationService.check_and_add` returns a `DeduplicationResult`, not a
`bool`. The reason is that `already_seen` is a *probabilistic* claim, and a
bare boolean strips away everything needed to judge it:

| Field | Answers |
|---|---|
| `already_seen` | Was this URL already recorded? |
| `fingerprint` | Under which identity was that decided? |
| `decision_timestamp` | When? |
| `estimated_false_positive_rate` | How much can the answer be trusted? |

The last field is the point. The same `True` means something quite different
in a filter that is 2% full and one that is 80% full, and a caller handed a
bare boolean has no way to tell the difference — so every caller ends up
treating a maybe as a certainty.

**Confidence is asymmetric, and the model says so.** When `already_seen` is
`False` the rate is exactly `0.0`, and that is a certainty rather than an
estimate: a negative answer means at least one bit was newly set, which
*proves* the URL had never been recorded. `is_certain` reports precisely
this. When `already_seen` is `True` the rate is whatever the filter's fill
implies.

**Why the rate can be `None`.** Reading the fill costs a `BITCOUNT` over the
whole array — 17 MiB at the default sizing. Doing that per URL would put an
O(m) scan on the hot path purely to decorate an answer that is already
correct, so it is not done. The service reports the fill from the most recent
`snapshot()` it was asked for, and `None` when none has been taken. `None`
says "unknown", which is the honest answer; reporting a stale-but-plausible
number instead would be worse, because nothing would distinguish it from a
current one.

**Where the fingerprint comes from.** The repository fingerprints to place
bits; the service fingerprints to report the identity. The composition root
hands both **the same `URLFingerprinter` instance**, so they cannot disagree
— two implementations would mean the reported identity was not the one the
bits were written at, which would send anyone investigating a wrongly
suppressed URL to the wrong bits. `URLFingerprinter` is declared in
`core.interfaces` for this reason: two layers now name it, and application
code may not import infrastructure.

This does mean the service holds a second collaborator besides the
repository. That is the cost of the port staying `check_and_add(url) -> bool`
while the result carries an identity the port does not return; the
alternative was widening the port, which would have made every implementation
responsible for reporting fingerprints it may not compute.

### Normalisation comes first

`DeduplicationService` normalises before fingerprinting, through the *same*
`normalize_url` the router and parser use. This is the same correctness
requirement that appears in both of those: `example.com/a` and
`example.com/a/` are one page, and letting them occupy two entries would have
the cluster crawl it twice while the filter reported itself working perfectly.

Normalisation is idempotent, so a caller that already canonicalised pays only
for the parse.

### What is not implemented, and why

**Scalable (expanding) Bloom filters.** The filter is fixed-size. Exceeding
its capacity does not fail — it raises the false-positive rate, and
`BloomSnapshot.estimated_false_positive_rate` is the honest signal. Growing a
filter in place means either rebuilding it (which cannot be done atomically
against a live cluster) or chaining filters (which turns one round trip into
one per generation). Neither is warranted before there is a deployment whose
capacity was actually mis-sized.

Consequently there is **no `BloomFilterExpanded` event**: a fixed-size filter
never expands, and defining vocabulary for a behaviour that does not exist
would be a placeholder. What does exist is a saturation signal — `snapshot()`
logs at WARNING once the measured rate passes the configured target, because
a saturated filter is silently discarding real URLs and nothing else would
report it.

### Measured cost

One million URLs, sized for one million at a 1% target:

| | Result |
|---|---|
| Fingerprint a URL | 1.05 µs |
| Place *k* = 7 bit positions | 1.45 µs |
| Insert, local array | 7.6 µs — ~131,000/s |
| Lookup, local array | 4.0 µs — ~253,000/s |
| Memory | 1.14 MiB — 9.6 bits/URL, **72× smaller** than the URL set |
| Estimated insertions | 999,953 against 1,000,000 actual (0.005% error) |
| False positive rate | 0.00956 measured, 0.01004 predicted, 0.01 target |

Through Redis, each operation is one round trip carrying 2*k* bit commands,
and that round trip dominates — which is why nothing in `check_and_add`
consults the snapshot, and why `snapshot()`'s `BITCOUNT` is kept off the
per-URL path entirely.

## Cluster observation

The cluster can now watch itself. Each node publishes a heartbeat on a timer,
each node periodically reads every heartbeat in the cluster, and the
difference between one reading and the next is recorded as nodes appearing
and disappearing.

```
node A                          Redis                        node A
──────                          ─────                        ──────
HeartbeatScheduler                                    HeartbeatScheduler
   │ every interval                                      │ every interval
   ▼                                                     ▼
HeartbeatPublisher ──▶ heartbeat:node-a  ◀──────── MembershipMonitor
   │                   heartbeat:node-b                   │
   │ (TTL expires                                         ▼
   │  on its own)                                  MembershipSnapshot
                                                          │
                                        compare with previous snapshot
                                                          │
                                              ┌───────────┴───────────┐
                                          NodeAppeared         NodeDisappeared
```

That is the entire behaviour. Nothing here decides that a node has failed,
nothing removes a node from the ring, and nothing redistributes work.

### Why observation is separated from failure detection

The two are separated because they are different *kinds* of thing. Observing
is reading a fact: at 12:00:05, these six nodes had unexpired heartbeats.
Detecting is applying a policy: how long an absence must last before it
counts, how many consecutive observations must agree, whether one node's
reading is enough to act on, what happens to the missing node's domains.

Keeping them apart buys three things.

**The policy is the part that changes.** Timeouts get tuned, quorum rules get
argued about, and a detector that was right for a six-node cluster on one
network is wrong for a sixty-node cluster on another. If detection were
built into the code that reads the store, every one of those changes would be
a change to the reading. Underneath a stable observation layer, detection can
be replaced wholesale without touching how the cluster is read.

**Observation is safe, so it can ship first.** Nothing in this layer can take
a node out of service. It writes one key per node and reads them back; the
worst it can do is log too much. That means it can run from the first day of
a cluster's life, accumulating a factual record — timestamped, tested, and
already correct — that a detector later consumes. Building detection first
would have meant shipping something that could evict a healthy node before
anything had ever verified that the heartbeats were arriving.

**A verdict cannot be tested without the facts it is built from.** Testing
"is this node dead" means constructing an entire cluster history. Testing
"which nodes were present" means constructing a list. The layering is what
makes the second possible, and the second is what a future detector's tests
will be written against.

The immediate consequence is visible in the vocabulary. There is a
`NodeStatus.DEAD`, and a `liveness_timeout_seconds` in configuration, and
neither is read by anything in this milestone. That is deliberate, and
`test_the_liveness_timeout_is_configured_but_unused` asserts it.

### Why membership changes are not failures

`NodeDisappeared` means **"missing from the latest observation"**. It does
not mean "failed", and the distinction is the whole point of the event.

A node leaves an observation for several ordinary reasons:

| What happened | Is it a failure? |
|---|---|
| Shut down cleanly for a deploy | No |
| Being rolled during an upgrade | No |
| Briefly slow, heartbeat TTL lapsed, will be back next tick | No |
| The observer's read to Redis timed out and came back short | No — nothing happened to the node at all |
| Process crashed, host lost | Yes |

Only the last is a failure, and an observation cannot tell which one it is
looking at. Treating them alike would mean reassigning a node's domains
every time it was redeployed, and — worse — every time the *observer* had a
bad second. The last row is the dangerous one: a store hiccup would otherwise
manufacture a cluster-wide failure out of a network blip on one machine.

So the layer is careful in three specific places:

- `NodeDisappeared` is logged at **INFO, not WARNING**. A clean shutdown
  produces this event, and an operator reading a warning would reasonably
  conclude something had gone wrong.
- The log record carries an explicit `interpretation` field saying it is not
  a failure verdict, so nothing downstream reads the line as one.
- A **failed read leaves the previous snapshot in place**. Replacing a real
  observation with an empty one would report every node in the cluster as
  having disappeared simultaneously, which is exactly the false alarm this
  layer exists to avoid.

The mirror-image rule applies to `NodeAppeared`: it records that a node is
present that was not present last time, not that the node just joined. A
node whose heartbeat lapsed and returned produces it too. The first
observation is a special case — everything appears, because there is no
earlier state to have been present in — and the log record says
`first_observation: true` so a startup burst does not read as a wave of
nodes joining.

### Why snapshots are immutable

A snapshot exists to be compared with the next one. That only works if the
earlier one still means what it meant when it was taken.

A mutable view that refreshed itself would make "what changed since last
time?" unanswerable: by the time the comparison ran, the previous state would
have quietly become the current one and every comparison would find nothing.
Immutability is what makes the comparison a fact rather than a race.

It also means a snapshot can be held, logged, handed to a status surface, or
compared long after the cluster has moved on, with nothing having to defend
it against concurrent modification. Two consequences follow from the model:

- The mapping is wrapped in a `MappingProxyType` and copied on construction,
  so a snapshot does not alias the dictionary it was built from — a caller
  mutating that dictionary afterwards cannot change what was observed.
- Ages are measured against `observed_at`, not against "now". A snapshot
  reports the same figures however long it is kept, which is what lets it be
  logged and re-read without the numbers drifting under it.

The snapshot also carries no verdict fields at all — no `healthy`, no
`failed`, no `dead`. `status_of()` returns `None` for a node that was not
observed, and `None` means "not observed", never `DEAD`. Turning an absence
into a status is precisely the step this milestone does not take.

### Scheduling lives in infrastructure

`HeartbeatPublisher` publishes one heartbeat and returns. `MembershipMonitor`
takes one observation and returns. Neither owns a timer, a loop, or a sleep —
`test_the_publisher_owns_no_loop` and `test_the_monitor_owns_no_loop` assert
that against the AST, so a stray `asyncio.sleep` in either is a test failure.

`HeartbeatScheduler` owns all of it. This is the same split the politeness
engine makes, where `next_wakeup()` computes an instant and the caller
decides what to do about it, and it exists for the same reason: business
logic that sleeps can only be tested by waiting, and tests that wait are
tests that eventually flake.

Everything time-related is injected — the `Clock` decides when the next run
is due, the sleep function decides how waiting happens — so the entire test
suite for this milestone runs against a synthetic timeline. A fake sleep
advances a fake clock and then raises `CancelledError`, which is exactly how
a real shutdown ends the loop, so the loop is exercised through its real exit
path rather than a test-only one. **There are no timing assertions anywhere
in these tests, because there is no timing.**

Three behaviours are worth stating:

**Publication never blocks crawling.** The scheduler runs the publisher on
its own background task. A slow or failing store delays the next heartbeat
and nothing else; the fetch loop never awaits a heartbeat and never learns
that one failed.

**Deadlines do not drift.** The next deadline advances from the previous
*deadline*, not from the moment the last run finished, so a run that takes
three seconds does not push every later run three seconds later.

**A missed interval realigns rather than firing a backlog.** After a long
stall, the schedule resets to "one interval from now" instead of publishing
the heartbeats it owes. Five heartbeats back-to-back tell an observer nothing
the latest one does not, and the burst would arrive exactly when the store is
least able to want it.

**Failures never stop the loop.** A publication that fails is ordinary, and
the right response is to try again next tick — not to stop announcing this
node for the lifetime of the process. Expected failures log at WARNING,
unexpected ones at ERROR with a traceback, and both continue. This is a
deliberate departure from the project's usual "let bugs crash loudly" rule:
a background loop that dies quietly would leave the node silent, and a silent
node looks, to every observer, exactly like one that has failed.

The publisher itself does *not* swallow failures — it raises, and the
scheduler decides that a failed publication is survivable. Putting that
policy in the publisher would leave a caller unable to tell a published
heartbeat from a lost one. One visible consequence: the sequence number
advances only on success, so it counts heartbeats the cluster could actually
have seen rather than attempts.

### What is in a heartbeat, and what a node may say about itself

A heartbeat carries the node's identity, the time it was sent, the node's own
`NodeStatus`, and the release it is running.

Everything in it is a *declaration by the node about itself*. In practice the
status is always `ACTIVE`: a node cannot honestly report itself `SUSPECTED`
or `DEAD`, because both are conclusions an observer reaches about a node that
has stopped speaking — and a node that has stopped speaking publishes
nothing. The field exists so a node can announce a state it genuinely knows,
such as draining before a planned shutdown, rather than leaving observers to
infer it from silence.

The version is there so a cluster mid-upgrade is visible in an observation
rather than having to be inferred from behaviour.

**No new Redis schema.** The same `heartbeat:{node_id}` key, the same TTL,
the same JSON codec — `status` and `version` are two more fields inside the
existing payload. They are *optional on read* and the schema version is
deliberately **not** bumped, because a cluster mid-upgrade contains
heartbeats written before the fields existed. A node that rejected those
would report its older peers as absent for the whole rollout, which is the
exact false alarm this layer exists to prevent. Adding optional fields keeps
old readers working too, since they ignore what they do not recognise. A
value that is *present but malformed* is still rejected: tolerating an absent
field is a compatibility decision, tolerating a corrupt one would be
misreading the format.

Liveness remains expressed as key existence rather than timestamp
comparison. A node that stops publishing disappears when its TTL expires,
with no reaper process and no clock comparison between machines — which is
what keeps this layer free of the one bug that plagues liveness code.

### Why `MembershipDiff` exists separately from failure detection

A snapshot answers *who was there*. Nothing watching a cluster actually asks
that — it asks *what moved*. `MembershipDiff` is that second answer,
computed once per observation from the pair of snapshots:

```
previous snapshot ─┐
                   ├──▶ MembershipDiff ── added_nodes
current snapshot ──┘                   ── removed_nodes
                                       ── status_changes
```

The comparison could have lived inside a future failure detector, which
would have kept a history of snapshots and re-derived the difference each
time it ran. Separating it is worth the extra type for three reasons.

**Comparing and judging have different stability.** *What changed* is
arithmetic: a set difference over two immutable observations, with exactly
one right answer and nothing to configure. *Whether a change means something
is wrong* is policy — how long an absence must persist, how many observations
must agree, whether one observer's reading is enough to act on. Policy is the
part that gets tuned and rewritten. Fusing them would put every timeout
adjustment in the same file as the set arithmetic, and each such change would
risk the part that was already correct.

**More than one consumer wants the comparison.** A status endpoint, a metrics
exporter, and an audit log all want to know what moved, and none of them
wants a verdict. If the comparison lived inside the detector, each would
either re-implement it — three chances to disagree about what "changed"
means — or import a failure detector to get at a set difference, inheriting a
policy it never asked for.

**It makes the detector small enough to be obviously right.** A detector that
consumes diffs holds a short history and applies its thresholds. A detector
that also compares snapshots has to be tested for both, and its comparison
bugs would look like policy bugs.

So the split is: **`MembershipMonitor` computes what changed;
`FailureDetector` decides whether those changes indicate failure.**

Three things follow from that, and each is asserted rather than assumed:

- **The diff interprets nothing.** `removed_nodes` means absent from this
  observation — not failed, for all the reasons `NodeDisappeared` sets out.
  `test_it_carries_no_verdict_fields` pins the field set, and
  `test_it_makes_no_liveness_decision` scans the class for `DEAD`,
  `SUSPECTED`, `timeout`, `liveness`, and `reassign`.
- **The events are derived from the diff**, not from a second comparison, so
  `NodeAppeared`/`NodeDisappeared` and `latest_diff` cannot disagree about
  what changed. `test_the_diff_agrees_with_the_events_that_were_logged`
  checks them against each other.
- **A status change emits no event.** The diff carries `status_changes`
  because a node's declaration moving from `ACTIVE` to anything else is a
  fact worth recording — but what that *means* is a judgement, so nothing is
  logged and no event is defined for it. It waits in the diff for a detector.

`status_changes` covers only nodes present in **both** snapshots. A node that
arrived has no earlier declaration to have changed from, and one that left
has no current one; their *presence* changed, not their declaration, and
conflating the two would double-count every arrival.

Computing the diff is pure and cheap — it is the `snapshot compare` row in
the measurements above, ~30 µs at 100 nodes — so the monitor computes it on
every observation and hands the same object to every consumer rather than
having each recompute it.

### How the next milestone consumes a snapshot

Failure detection does not need new plumbing. It needs a policy that reads
the stream this layer already produces:

| It already has | What detection adds |
|---|---|
| `MembershipSnapshot` per observation, immutable and timestamped | A rule over a *sequence* of them |
| `MembershipDiff` per observation — added, removed, status changes | The judgement that a removal is a failure |
| `age_of(node)` and `oldest_heartbeat` | Comparison against `liveness_timeout_seconds`, already in configuration and already unused |
| `NodeStatus` with `SUSPECTED` and `DEAD` | The transition that assigns them |
| `NodeDisappeared` as a fact | `NodeLeft` as a verdict, and `OwnershipChanged` as the consequence |

Concretely, a detector subscribes to observations rather than to the store.
It reads `latest_diff` instead of comparing snapshots itself, keeps a short
history of those diffs, applies its timeout to `age_of(node_id)`, promotes a
node to `SUSPECTED` after one threshold and `DEAD` after another, and only
then calls `OwnershipService.remove_node` —
which already exists, and whose effect on the ring is already tested. The
ring recomputes, ~1/N of domains move onto surviving nodes, and the existing
consistent-hashing guarantees do the rest.

Nothing in that requires changing the publisher, the monitor, the scheduler,
or the snapshot. That is the point of drawing the line here.

### Measured cost

Cluster sizes of 100 and 1,000 nodes, arithmetic isolated from the store:

| | 100 nodes | 1,000 nodes |
|---|---|---|
| Build a snapshot | 30.5 µs | 305 µs |
| Compare two snapshots | 30.6 µs | 296 µs |
| Full observation | 0.10 ms | 0.90 ms |
| Observations per second | ~9,700 | ~1,100 |

Publishing costs 4.9 µs and ~204,000/s, and is flat in cluster size — it is
one write per node however many peers exist. Observation is linear, which is
the shape to expect and the reason the two have separate intervals
(`CRAWLER_HEARTBEAT_INTERVAL_SECONDS` and
`CRAWLER_HEARTBEAT_MONITOR_INTERVAL_SECONDS`): a 1,000-node cluster observed
every ten seconds spends under a tenth of a percent of one core on knowing
who is there.

Through Redis each observation is a `SCAN` plus an `MGET`, so the round trip
dominates and the arithmetic above is the floor rather than the cost.

## The Redis coordination layer

Redis is a **coordination store**, not a database of record and not a
decision-maker. It holds exactly three things:

| Key | Holds | Written by |
|---|---|---|
| `ring:nodes` | Set of **physical** node identifiers — membership only | `RedisOwnershipRepository` |
| `heartbeat:{node_id}` | Latest liveness signal, with a TTL | `RedisHeartbeatRepository` |
| `domain_rate:{domain}` | Token-bucket state, no TTL | `RedisRateRepository` |
| `crawler:seen-urls` | Bit array of discovered-URL fingerprints, no TTL | `RedisBloomRepository` |

The heartbeat payload gained `status` and `version` with cluster observation.
Same key, same TTL, same codec — see *Cluster observation* for why the schema
version was deliberately not bumped.

Durable frontier storage is deliberately absent; it arrives with its own
milestone. The seen-URL key is configuration rather than a derived name, so a
deployment can keep separate filters per corpus.

### Why Redis stores coordination state only

The distinction that matters is between **facts that must be shared** and
**conclusions that can be derived**. Only facts go in Redis:

- *Who is in the cluster* cannot be derived — a node only knows its peers if
  someone tells it. That is a fact, so it is stored.
- *Who is alive* cannot be derived — liveness is observed, not computed. Fact,
  stored.
- *How many tokens a domain has left* accumulates across nodes and restarts.
  Fact, stored.
- *Who owns `example.com`* is a pure function of membership. **Conclusion,
  never stored.**

Storing a derived conclusion creates a second source of truth that can
disagree with the computation, and then something has to reconcile them.
Keeping Redis to facts means there is nothing to reconcile.

### Why ownership is still computed locally

Given identical membership, every node builds an identical
`ConsistentHashRing` and reaches the same answer independently. Writing a
`domain → node` table into Redis would buy nothing and cost plenty:

1. **It cannot be more correct than the computation.** The table would be
   generated *from* the ring. Any disagreement is a bug in the table.
2. **It would need invalidating on every membership change.** A single node
   joining changes ~1/N of assignments; a stored table means rewriting them,
   transactionally, while other nodes read it. The computation just... changes.
3. **It would turn a microsecond into a millisecond.** Resolution is ~2 µs of
   local arithmetic (see the consistent-hashing section). A Redis round trip
   is three orders of magnitude slower.
4. **It would make ownership unavailable when Redis is.** Nodes can keep
   crawling their existing domains through a Redis outage, because the ring
   they hold in memory still answers every ownership question.

So `OwnershipService.owner_for()` touches no repository at all — its
dependency list has a ring and a resolver, and no store.

### Why the request hot path never touches Redis

Per fetched URL the crawler asks "is this domain mine?". At crawl rates that
question is asked constantly, so its cost sets the ceiling on throughput:

| | Cost | On the hot path? |
|---|---|---|
| `get_owner(domain)` | ~2 µs, local binary search | **Yes** |
| Membership read | Redis round trip | No — on join/leave only |
| Heartbeat publish | Redis round trip | No — on a timer |
| Rate state read/write | Redis round trip | No — per fetch decision, later milestone |

Redis is touched when *membership changes* or on a *timer*, both of which are
rare and off the per-URL path. This is what makes ownership resolution
survive a coordination-store outage rather than stall on it.

### Adapter design

- **Async throughout.** Every repository method is `async`, using redis-py's
  asyncio client. There is no synchronous Redis call anywhere; a blocking one
  would stall the event loop that the whole crawler runs on.
- **Errors are translated at the boundary.** `redis.exceptions.*` never
  escapes `infrastructure/persistence`. Everything surfaces as
  `PersistenceError`, with the client exception chained as `__cause__`. That
  is what lets the repository ports actually be swappable — application code
  cannot accidentally depend on Redis-shaped failures.
- **Retries are bounded and selective.** Only transient failures (connection
  reset, timeout, `BUSY loading`) are retried, with exponential backoff
  capped at a ceiling and full jitter so a cluster that lost Redis together
  does not retry in lockstep on recovery. `AuthenticationError` subclasses
  `ConnectionError` but is explicitly excluded: retrying a wrong password
  only delays the error.
- **Liveness is expressed as key existence, not timestamp comparison.**
  Heartbeats carry a TTL, so a node that stops publishing disappears without
  a reaper process — and without comparing clocks across machines, which is
  the usual source of liveness bugs.
- **`SCAN`, never `KEYS`.** Enumerating heartbeats uses a cursor so no single
  call blocks the server across the whole keyspace.
- **One pool, owned by an object.** `RedisConnectionProvider` holds the pool;
  the composition root creates it and `aclose()` releases it. No module-level
  client, no global state — two providers can coexist, which is exactly what
  the tests rely on.
- **Rate state carries no TTL.** Expiring a token bucket would silently
  restore a full burst allowance and quietly break politeness.

### Serialization

Payloads are JSON, never pickle: stored bytes are read by every node,
inspected with `redis-cli` during incidents, and must not be able to execute
code on load. Codecs live in `infrastructure/persistence/serialization.py` —
core models have no `to_json`/`from_json` and remain unaware they are stored
at all.

Every payload carries a schema version, and readers reject versions they do
not recognise rather than misreading a future format. Timestamps must be
timezone-aware to be encoded: a naive datetime is ambiguous once two nodes
sit in different zones, so the storage boundary is where that convention is
enforced rather than hoped for.

### The membership/ownership separation (mandatory)

This is a standing architectural rule, not a milestone-3 implementation
detail. It holds for every milestone from here on:

> Redis persists **physical node membership only**. It never persists a
> `RingSnapshot`, never virtual nodes, and never a domain-to-node
> assignment. Each node reconstructs an identical ring **locally** from
> exactly three inputs — the physical node IDs, the configured virtual-node
> count, and the deterministic hash function — and every ownership decision
> is computed locally.

| Input to the ring | Where it comes from |
|---|---|
| Physical node IDs | Redis (`ring:nodes`) — the one shared fact |
| Virtual-node count | Local configuration (`CRAWLER_HASH_RING_VIRTUAL_NODES`) |
| Hash function | Code (`Sha256HashFunction`, deterministic by contract) |

Everything else about the ring — 768 virtual nodes for a 6-node cluster,
their positions, and every domain's owner — is recomputed, never read.
Redis stores 6 short strings for that same cluster.

The virtual-node count being *configuration rather than shared state* is
deliberate: it is an input to local reconstruction, not something the
cluster negotiates. The consequence is that a deployment must hold it
uniform across nodes, since differing counts build different rings from
identical membership.

**Enforcement.** `tests/test_membership_invariant.py` checks this rather
than trusting it. It asserts that stored members are plain node-ID strings
in a Redis set (not documents), that stored size tracks physical nodes and
not virtual nodes, that `ring:nodes` is the only ring key, that two nodes
loading the same membership agree on every owner, and that ownership still
resolves after the Redis connection is closed. A static guard additionally
fails if the identifiers `RingSnapshot`, `VirtualNode`, or `virtual_nodes`
appear anywhere in `infrastructure/persistence` — so a future milestone
cannot start persisting derived ring state without the suite going red.

## Errors

All deliberate failures derive from `CrawlerError`, so process boundaries
(CLI, worker loops) can distinguish *expected* failures
(`except CrawlerError`) from genuine bugs, which are allowed to crash the
process loudly. Subsystem-specific errors (`HashRingError`,
`BloomFilterError`, …) exist now so adapters written later have precise
types to raise from day one.

## Events

`crawler.core.events` defines immutable facts (`HeartbeatReceived`,
`OwnershipChanged`, …) extending `DomainEvent`, which stamps identity and
UTC time automatically. This is an *internal* event model — deliberately not
a message broker. A dispatcher arrives in a later milestone; defining the
event vocabulary first lets services publish facts without caring who
listens.

## How future milestones fit

Each subsequent milestone fills in a hole that already has a shape:

| Milestone | Lands in | Implements port(s) | Core changes needed |
|---|---|---|---|
| ~~Redis coordination~~ ✅ | `infrastructure/persistence` | `RingMembershipRepository`, `HeartbeatRepository`, `RateRepository` | port vocabulary aligned; `HashRingConfig`/`RedisConfig` extended |
| ~~URL execution pipeline~~ ✅ | `infrastructure/scheduling`, `application` | `Frontier` | `ForwardingEnvelope`/`FrontierSnapshot` models, `FrontierConfig`, normalisation |
| Frontier persistence | `infrastructure/persistence` | `FrontierRepository` | none |
| ~~Consistent hashing~~ ✅ | `infrastructure/hashing` | `HashRing`, `OwnershipResolver` | ports refined, `VirtualNode`/`RingSnapshot` models added |
| ~~Heartbeats & cluster observation~~ ✅ | `application` + `infrastructure` | uses `HeartbeatRepository` | `MembershipSnapshot`, heartbeat gains status and version, observation events, `monitor_interval_seconds` |
| ~~Bloom filter / deduplication~~ ✅ | `infrastructure/persistence` | `BloomRepository` | `URLFingerprint`, `BloomSnapshot`, port replaced by atomic `check_and_add`, dedup events |
| ~~Local politeness engine~~ ✅ | `infrastructure/scheduling` | `DispatchGate` | `PolitenessSnapshot` model, `Clock`, `dispatch_lookahead` |
| Adaptive rate control (AIMD) | `infrastructure/scheduling` | `RatePolicy` | none — replaces `ConstantRatePolicy` |
| ~~HTTP fetching~~ ✅ | `infrastructure/http` | `Fetcher` | `FetchResult` extended, `HttpConfig`, fetch events |
| ~~HTML parsing & link extraction~~ ✅ | `infrastructure/http` | `Parser` | `ParseResult` model, `RobotsDirective`, parse events |
| ~~Cross-node forwarding~~ ✅ | `infrastructure/network` | `ForwardingTransport`, `EnvelopeRegistry` | `EnvelopeID`, `ForwardingResult`, envelope gains identity and creation time, `ForwardingConfig`, forwarding errors and events |
| Status/monitoring | `presentation/status` | `StatusReporter` | none (ring visualization already landed here) |
| Event dispatcher | `infrastructure/messaging` | consumes `core.events` | none |

The intended end state for each milestone: write the adapter, add its wiring
line to `build_composition_root`, add behaviour methods to the relevant
service. The core contract — models, ports, exceptions, events — should not
need to change shape.
