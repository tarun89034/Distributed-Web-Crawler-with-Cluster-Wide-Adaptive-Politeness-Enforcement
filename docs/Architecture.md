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
| `OwnershipRepository`, `RingMembershipRepository`, `HeartbeatRepository`, `RateRepository`, `BloomRepository` | cluster state persistence (Redis) |
| `FrontierRepository` | a domain-partitioned frontier store — reserved for future extension, intentionally unimplemented |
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

The frontier is **per node**, not a shared queue in Redis. That follows
directly from the ownership model: a node only ever crawls domains it owns,
so its queue is private by construction. Nothing else needs to read it, and
making it shared would buy coordination nobody asked for.

The consequences are worth stating plainly:

- **No round trip on the hot path.** Enqueue costs ~2.7 µs and dequeue
  ~1.7 µs against ~100 µs+ for a Redis operation over a network.
- **No contention.** A shared queue would need every node competing on the
  same keys, with the attendant locking or atomic-pop dance.
- **It survives a Redis outage.** A node keeps draining work it already
  holds.

*Private* is not the same as *ephemeral*, and the two were separated later:
`DurableFrontier` journals the same queue to a per-node SQLite file and
replays it at startup, behind the same `Frontier` port and chosen by
configuration. See [Frontier durability](#frontier-durability). The journal is
per node for the same reason the queue is — two nodes sharing one file would
each recover the other's URLs and crawl domains they do not own.

What a bounded frontier still costs is a *dropped discovery* when it is full,
and durability does not change that: `DurableFrontier` delegates capacity to
the `LocalFrontier` it holds. Raising `CRAWLER_FRONTIER_MAX_SIZE` is the only
thing that helps.

`FrontierRepository` is a **different port for a different shape** — a
domain-partitioned store, answering "what is outstanding for this host?"
rather than "what is next?". It is reserved for future extension and is
intentionally unimplemented; durability arrived through `Frontier` because
what needed to survive was the dispatch queue rather than a per-domain index.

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
`RatePolicy.current_rate(domain)` when it first sees a domain. Two
implementations exist: `ConstantRatePolicy`, which returns the configured rate
for every domain, and `AdaptiveRatePolicy`, which returns what each domain has
been observed to tolerate. The politeness controller cannot tell them apart,
and `CRAWLER_RATE_ADAPTIVE` chooses between them at the composition root.

Note what stayed behind: **burst capacity is not a policy concern.** The
policy answers "how fast", which the bucket's refill rate expresses.
Capacity describes how bursty the enforcement mechanism is willing to be, and
remains configuration — a decision the adaptive controller inherited rather
than revisited, since adapting capacity as well would put two dials on one
signal.

`RatePolicy.update_rate(domain, feedback)` is the reporting side.
`RateFeedback` carries a `RateOutcome` — success, throttled, server error,
timeout, client error — chosen by what each says about *load* rather than by
status code: a `404` and a `200` both mean the site is coping, while a `503`
and a timeout both mean it is not. `CLIENT_ERROR` exists precisely so a wave
of 404s is not mistaken for overload.

Feedback deliberately carries no domain of its own, since the policy receives
the domain alongside it; duplicating it would create two fields that could
disagree.

#### How the adaptive (AIMD) controller fitted

Adaptive control replaced exactly one class, and every seam it needed was
already here. This is the record of which ones, since the claim that a port
paid for itself is worth checking rather than asserting:

| Seam | What it turned out to be for |
|---|---|
| `RatePolicy` | Where AIMD lives. `AdaptiveRatePolicy` implements it over a `RateController`; nothing downstream was given a name for either. |
| `PolitenessController.record_feedback(...)` | Passes an observation to the policy and re-syncs the bucket if the rate moved. Written for this and used unchanged — with the constant policy it was a no-op, and that was the only difference. |
| `TokenBucket.set_refill_rate(...)` | Credits elapsed time at the *old* rate before switching, so retuning never retroactively reprices time already served and the existing balance survives. Called with a changed value for the first time. |
| `register_retry_after(...)` | The "back off hard" path, independent of any rate. Now driven by `RateFeedbackProcessor` alongside the rate decrease. |

Nothing else changed. The gate, the frontier, the scheduler, and the
round-robin consume whatever rate the bucket currently holds and have no
opinion about how it was chosen. `PolitenessController.set_rate` remains as a
manual operational override that bypasses the policy.

The full design is in *Adaptive rate control* below.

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
item's total age and this attempt's age. `attempt_number` is filled from
`QueueEntry.attempt`, so a retry arrives at the fetcher knowing which attempt
it is — see [Retry of failed fetches](#retry-of-failed-fetches).

The shape also keeps the signature stable. Deadlines and trace identifiers
extend the context rather than growing `fetch()`'s parameter list, so the
`Fetcher` port stops changing once callers pass a context. Retries were the
first concern to take that route, and they did so without touching the port
at all.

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
declaring `nofollow` still yields its links.

Those declarations are now **acted on** — in `CrawlerService`, one layer up.
The parser still reports and still decides nothing, which is the point: the
directive is a fact about the document, and withholding a page's links is a
decision about the crawl. Guards in `test_robots.py` fail the build if the
parser module ever names `Disallow`, `Crawl-delay`, or `RobotsPolicy`.

### Robots enforcement

`robots.txt` is retrieved, parsed, cached, and obeyed by
`CachingRobotsPolicy` in `infrastructure/http`, behind the `RobotsPolicy`
port. Four decisions shape it.

**The check sits between dispatch and fetch, and nowhere else.** Three
properties make that the only place it fits:

- It is *after* `SchedulerService.dispatch_next` has returned, so it cannot
  open a suspension point inside the inspect-to-consume window — which has
  none and must keep having none, or a concurrent dispatcher could consume an
  entry other than the one it inspected.
- It is on the *one* path every URL takes. Seeds, local discoveries, and work
  forwarded in by peers all converge on the frontier, so one check covers
  three admission routes; enforcing at admission would need it in three
  places.
- It runs on the node that *owns* the domain, which is the node that would
  fetch it. Each node therefore retrieves `robots.txt` only for hosts it is
  responsible for, and the cache partitions itself along the ring with
  nothing coordinating it. Checking at admission would put rules for every
  domain on every node.

**Matching lives in infrastructure, behind a port.** RFC 9309's longest-match
precedence is an algorithm, and algorithms here sit beside consistent hashing
and the token bucket rather than in the domain model. `core/models/robots.py`
holds what a host published; `RobotsMatcher` decides what it means for a
path. Literal prefixes — nearly every rule on the web — are matched with
`str.startswith` and never reach the regular-expression engine, which is
worth 2–3× on the dispatch path.

**One retrieval per origin per TTL, however many workers ask.** The first
caller to find nothing held issues the request; every other caller for that
origin waits on the same one. Without it, a node coming up with thirty-two
workers and a frontier full of one host would open thirty-two connections to
fetch one small file — the exact behaviour the protocol exists to prevent,
performed while asking permission to behave well.

**A `Crawl-delay` is enforced by the politeness gate, not the policy.** The
policy decides *whether*; the controller decides *when*, and already owns
every other reason a domain waits. A domain waits for the longest of its
outstanding constraints — `Retry-After`, `Crawl-delay`, token bucket — never
the shortest, because each is a separate promise and satisfying one says
nothing about the others. That is also why the delay is not a rate-policy
concern: a policy answers "how fast may this be crawled" and revises its
answer as evidence arrives, while a published delay is an instruction and is
not open to revision. An adaptive policy that has learned a faster rate
cannot override it.

The verdict carries the delay outward and `CrawlerService` reports it through
the `CrawlDelaySink` port, so the policy stays a pure question-answerer with
no side effects and the application layer never names `PolitenessController`.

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

## Event dispatch

Thirty-nine domain events existed, fully modelled, from the milestones that
introduced their subsystems — constructed, given ids, written into a log
record, and dropped. Milestone 17 gave **twenty-four of them** somewhere to
go without changing a single one of them. Milestone 18 added two more, which
brings the definitions to forty-one and the published set to twenty-six.

The fifteen that are not published are not an oversight, and the split is
worth holding in mind when reading the stream. Ten are constructed inside
adapters — `TokenConsumed`, `RateIncreased`, `RobotsRetrieved` and their like
— and reach a log record only, because publishing is an application-layer act;
widening the stream to include them needs the same `EventPublisher` port
passed one layer down rather than a new seam. Five are defined and constructed
nowhere at all, superseded by more specific events before the subsystems that
would have emitted them were built.

### Why the publisher and the dispatcher are different ports

A service in the middle of orchestrating a crawl needs exactly one
capability: hand over a fact and carry on. `EventPublisher` is that single
method, and it is the only eventing port the application layer is permitted
to name. `EventDispatcher` adds `subscribe` and `unsubscribe`, and is
consumed only at the composition root.

The split is enforced by the type system rather than by convention. The
services are handed the *same object*, typed as `EventPublisher`; a service
that wanted to register a subscriber mid-crawl could not, because the type it
holds has no such method. That matters because registration is a wiring
decision, wiring happens once in one place, and a service that could
subscribe things at runtime would be a second composition root.

### Why every eventing method is synchronous

Publishing happens between a dispatch and a fetch, inside politeness
bookkeeping, and inside the scheduler's `dispatch_next`. A synchronous
signature is a **structural guarantee** that no publish site can introduce a
suspension point into a path that must not have one — the inspect-to-consume
window most of all, where an `await` would let a concurrent dispatcher consume
an entry other than the one it inspected.

The relationship between publication and delivery is the dispatch *strategy's*
business, not the signature's: an inline dispatcher delivers before `publish`
returns, a queued one after, and the signature is identical either way. That
is precisely what lets the strategy be configuration rather than code.

Subscribers are synchronous for the matching reason. They are observers of
facts, not participants in the crawl, and an observer that needs I/O should
buffer locally and flush on its own schedule rather than borrow the crawl's
event-loop time.

### Two strategies behind one port

The same shape the frontier and the rate policy take: the composition root
chooses, and nothing above the port can tell which it got.

`InlineEventDispatcher` delivers to every subscriber inside `publish`. It is
the default, and the simplest correct design while every subscriber is an
in-process counter — measured at 3.3 µs per publish with all three built-ins
against a crawl iteration whose next step is a network fetch. It also buys a
property tests and operators both lean on: when `publish` returns, every
observer has seen the event, so a metric read immediately afterwards already
includes it.

`QueuedEventDispatcher` appends to a bounded deque and returns; one background
task drains it in FIFO order. Publishing then costs 0.29 µs and a slow
subscriber costs backlog rather than crawl time. The single-consumer design is
deliberate: draining on a pool would be faster and would interleave events
from one crawl iteration, and a stream whose order cannot be trusted is one
every consumer must re-sort or mistrust.

The drain task is created lazily, on the first publish made inside a running
loop. A dispatcher is built at the composition root before any loop exists,
and a component needing a separate `start()` would be either one more
lifecycle step every entry point must remember or a queue that silently never
drains when one forgets. Events published before any loop simply wait, and
leave in order once one runs.

### Overflow drops the newest

An observability queue must never apply backpressure to the crawl it observes,
so a full queue discards the incoming event rather than delaying the
publisher — and counts every drop, because a stream with silent holes is worse
than one with holes you can see.

**Newest rather than oldest**, which is the opposite of what a cache would do.
Subscribers have already been promised the oldest events in order; evicting
from the front would rewrite a history the stream has partially delivered. The
flight recorder inverts this and evicts from the front, correctly — a recorder
exists to hold the *newest* history, and there its ring is the whole point.

### Failure containment

A subscriber's exception is counted, logged, and goes no further: not to the
publisher, not to the other subscribers, not to the next event. The boundary
is drawn around a **single** subscriber, for the same reason
`CrawlerService._place` draws it around a single link — one broken observer
must not cost the others their view.

The first failure per subscriber logs with a full traceback at ERROR, because
a raising subscriber is a bug. Repeats log at DEBUG, because a subscriber
broken on *every* event would otherwise turn one bug into a log flood that
buries the crawl's own records.

That containment is what makes it safe to add a subscriber without auditing
every publish site. It also means a subscriber cannot use an exception to
influence the crawl, which is the point: events describe facts, and nothing
about what happens next may depend on who heard.

### Where `RobotsDenied` is published, and why it moved

The robots policy decides; `CrawlerService` publishes. The fact the stream
carries is not "the rules forbid this" but "this crawler therefore did not
fetch it", and obedience is the application layer's act rather than the
policy's. Keeping the policy free of publication also keeps it a pure
question-answerer: a caller of `evaluate()` gets an answer and no side
effects.

Events constructed only inside infrastructure — `FetchStarted`,
`TokenConsumed`, `RobotsRetrieved`, the rate events — remain log records.
Publishing is an application-layer act this milestone, which is the
conservative reading of "Application publishes events; Infrastructure
dispatches them". Widening it needs no new seam: the same port, passed one
layer further down.

### Why in-process, and not a broker

The events are facts about *this node*, their consumers run beside them, and a
broker would add a network hop, a serialisation format, and an availability
question to a path whose entire job is to never affect the crawl. A crawler
that stopped making progress because its metrics topic was unreachable would
have inverted the relationship this design exists to establish.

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

The immediate consequence was visible in the vocabulary: at the time this
layer shipped there was a `NodeStatus.DEAD` and a `liveness_timeout_seconds`
in configuration, and nothing read either. That was deliberate, and
`test_the_liveness_timeout_is_configured_but_unused` asserted that the
observation layer did not.

It still does not. The detector that arrived with *Failure detection and
ownership recovery* below is what consumes the timeout, one layer up and
behind its own configuration section — which is exactly the seam this
separation was drawn to leave.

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

### How the next milestone consumed a snapshot

Failure detection needed no new plumbing, only a policy over the stream this
layer already produces. What it took, and what it added:

| This layer already had | What detection added |
|---|---|
| `MembershipSnapshot` per observation, immutable and timestamped | A rule over a *sequence* of them |
| `MembershipDiff` per observation | Context for the log record; the detector's own history is what decides |
| `age_of(node)` | The staleness test that makes presence necessary but not sufficient |
| `liveness_timeout_seconds`, configured and unread | A wall-clock floor on eviction |
| `NodeDisappeared` as a fact | `NodeSuspected` and `NodeUnavailable` as verdicts, and `OwnershipRebuilt` as the consequence |

Two things went differently from what was sketched here, and both are worth
recording because the difference is the interesting part.

**The verdict got its own vocabulary.** The plan was to promote a node to
`NodeStatus.SUSPECTED` and then `DEAD`. That turned out to conflate two
opposite things: `NodeStatus` is what a node *declares about itself*, and a
verdict is what an observer *concludes about it*. They needed separate
types — see *Vocabulary* in the failure-detection section — so `FailureState`
was added and `NodeStatus` left alone.

**Nothing calls a "remove node" method.** The detector reaches a conclusion
and stops; `OwnershipRebuilder` makes ring membership equal the set of nodes
that should hold domains, which registers and unregisters as needed. Framing
it as "rebuild to this membership" rather than "remove that node" is what
makes recovery and rejoining the same operation, and gives the refusals
somewhere to live.

Nothing in either required changing the publisher, the monitor, the
scheduler, or the snapshot. That is the point of drawing the line here.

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

## Adaptive rate control

Every domain now finds its own crawl rate. A site that answers promptly is
crawled a little faster; a site that throttles, errors, or times out is
backed off from at once. Nothing is configured per site, nothing is
predicted, and the scheduler is not aware any of it is happening.

```
FetchResult / NetworkError
        │
        ▼
RateFeedbackProcessor ── classify ──▶ RateFeedback
        │                              (outcome + latency + status + Retry-After)
        ├──────────────▶ PolitenessController.record_feedback()
        │                        │
        │                        ▼
        │                AdaptiveRatePolicy  ── the RatePolicy port
        │                        │
        │                        ▼
        │                  RateController    ── AIMD, per domain
        │                        │
        │                        ▼
        │                  TokenBucket.set_refill_rate()
        │
        └── if Retry-After ─▶ PolitenessController.register_retry_after()
```

Three components, and the seams between them all existed already. The
politeness controller's `record_feedback` had forwarded observations to a
policy and re-synced the bucket since the politeness milestone; with the
constant policy the answer never moved, and that was the only difference.

| Component | Answers |
|---|---|
| `RateFeedbackProcessor` | What does this response say about the site? |
| `RateController` | Given that, how fast should the site be crawled? |
| `AdaptiveRatePolicy` | The `RatePolicy` port, over the controller |

### Why AIMD

The crawler cannot know what rate a site will accept. Sites do not publish
it, it varies by time of day, and it depends on how much of the site's
capacity everyone else is already using. The only way to find out is to try —
which makes this a congestion control problem, and specifically the one TCP
has: a shared resource of unknown, unannounced, changing capacity.

What makes additive-increase/multiplicative-decrease the right answer is that
the two ways of being wrong are not equally bad. Crawling too slowly costs
the crawler time. Crawling too fast costs the *site* — and gets the crawler
blocked, which costs it everything. So the scheme has to probe cautiously and
retreat quickly, and that asymmetry is precisely what AIMD encodes.

The alternatives fail in ways worth naming:

| Scheme | What goes wrong |
|---|---|
| Fixed rate | Cannot be right for two sites at once. Set it for the weakest and every strong site is crawled at a fraction of what it would happily serve; set it for the strongest and the weak ones fall over. |
| Multiplicative increase | Doubles past the limit before noticing. Every probe overshoots by up to 100%, and the overshoot lands on the site. |
| Additive decrease | Sheds load more slowly than the site is being harmed by it. A failing site needs relief now, not in twenty requests' time. |
| **AIMD** | Probes by a small step, retreats by a factor. Converges on a sawtooth just under the site's tolerance, where every excursion above it is one step tall and one observation long. |

Measured against a simulated site that refuses above a known capacity, the
asymmetry is visible directly: a crawler starting at four times a site's
capacity is back under it within two responses, while climbing from a tenth
of capacity back up to it takes eighty-five.

### Why the increase needs a run of successes

One success is not evidence that a rate is sustainable. A site under strain
still answers *some* requests, so increasing on the first good response would
have the rate climb straight back into the region that just caused a failure,
fail again, halve again — a domain that oscillates rather than converging.

So an increase requires `successes_before_increase` consecutive prompt
successes, and any congestion signal clears the run. Recovery from a decrease
therefore has to earn the full threshold again from scratch, which is what
makes the climb back genuinely gradual instead of a snap-back that repeats
the mistake immediately.

The dial trades convergence speed against steadiness, and the trade is real
in both directions — a threshold of one converges fastest and hunts most.

### Latency is a brake, not a reverse gear

A successful response that took a long time does not decrease the rate. It
resets the success run.

The distinction matters because response time is not a complaint. A site that
is simply slow — small server, heavy pages, far away — has not objected to
anything, and treating latency as congestion would peg it at the floor
forever despite it never once refusing a request. But a site *slowing under
load* is telling you something before it starts refusing, and probing harder
is the wrong response to that. Declining to increase gets the caution without
the false positive.

A response with no latency measurement is not treated as slow. The absence of
a measurement is not a bad one, and a transport that does not time its
requests should not have every success silently refused credit.

### A 404 is not a rate signal

`CLIENT_ERROR` changes nothing at all, and — unlike a slow success — does not
even interrupt the success run.

A `404` is a site coping perfectly with a request for something that is not
there. Counting it as failure would have a crawl of a site with many dead
links throttle itself for no reason; counting it as success would let a wall
of 404s argue for crawling harder. It is not evidence about capacity in
either direction, so it is not treated as any. The same reasoning covers the
crawler's *own* limits: a body over the size cap and a redirect chain over
the hop limit are both failures, and neither is the site's fault, so both
classify as `CLIENT_ERROR` rather than as congestion.

### Why every domain has independent state

A rate is a fact about one site's infrastructure — its capacity, its rate
limiter, how much of it is already spoken for. None of that transfers to
another site, so nothing here is shared or aggregated. State is keyed by
domain, and the only shared values are the configured bounds, which are
policy rather than observation.

Sharing would be wrong in both directions at once: the strong site throttled
to protect the weak one, the weak site hammered because the strong one coped.
But the worse problem is that sharing would make sites *interact*. A `503`
storm on one domain would slow the crawl of every other domain, turning one
site's bad afternoon into a cluster-wide slowdown whose cause is invisible
from any of the affected domains. Independent state means a domain in trouble
is a domain in trouble, and nothing else changes.

Each domain records what the brief calls its complete state: current rate,
burst capacity, last adjustment, consecutive successes, consecutive failures.
Two of those are worth explaining.

**Burst capacity is recorded but never adapted.** Capacity says how bursty
enforcement is willing to be, which is a property of the mechanism rather
than of what the site tolerates — the same reasoning that kept it out of the
`RatePolicy` port in the first place. Adapting it as well would put two dials
on one signal, chasing each other. It appears on the state so that one object
describes the domain completely, and `test_burst_capacity_is_not_adapted`
pins it across successes, throttles, and timeouts alike.

**Consecutive failures are reported, not acted on.** The decrease happens on
the *first* congestion signal, not the *n*th. The count measures how long a
site has been unhappy, which is what says whether backing off is working —
a rising count while the rate falls means it is not.

### How Retry-After interacts with AIMD

A site sending `Retry-After` has answered two different questions at once,
and both are honoured through different mechanisms.

| Question | Answered by | Enforced by |
|---|---|---|
| May this domain be contacted before instant *T*? | The header's deadline | `PolitenessController`, outranking any number of tokens |
| How fast should it be crawled once it may be? | A multiplicative decrease | The token bucket's refill rate |

Doing only one is worse than it looks. Honouring the deadline alone would
have the crawler wait exactly as long as asked and then resume at the very
rate that provoked the request — polite once, then straight back to the
behaviour the site objected to, which is how a crawler gets itself blocked
while believing it is behaving. Decreasing alone would ignore a site that
stated its terms in words rather than leaving them to be inferred.

So `RateFeedbackProcessor` makes both calls for one header, and that is
exactly why the `RateFeedbackSink` port has two methods rather than one. The
`RateController` does not enforce the deadline — it records what was seen so
the domain's state is complete, and `test_enforcement_is_left_to_the_politeness_gate`
asserts against the source that it holds no enforcement path. Two enforcers
of one deadline would be two answers to "may this domain be contacted".

A `Retry-After` decreases the rate **whatever the status it arrived with**,
including a `200`. The header is the instruction; the status is not the whole
story.

Two parsing decisions follow from the same principle. The header comes in two
forms — a delay in seconds and an HTTP-date — and both are supported, because
supporting only the first would silently ignore every site that chose the
second. And a header the crawler *cannot* parse is treated as absent rather
than as zero: a malformed value says nothing, and reading it as "retry
immediately" would turn a site's attempt to slow the crawler down into
permission to continue at full speed.

### Why the scheduler remains unaware

`SchedulerService` gained nothing, lost nothing, and names nothing from this
milestone. Neither did `LocalFrontier`. The politeness controller changed not
one line. That is not a happy accident — it is what the ports were put there
for, and it is asserted rather than assumed:
`test_the_scheduler_names_no_rate_machinery` scans the scheduler's source for
`RatePolicy`, `RateController`, `RateFeedback`, `current_rate`, and
`update_rate`, and fails if any appears.

The layering that makes it work was drawn two milestones earlier:

```
SchedulerService     which URL next?          knows: Frontier, DispatchGate
      │
PolitenessController may it go now?           knows: RatePolicy, TokenBucket
      │
RatePolicy (port)    how fast, in principle?  knows: nothing
      │
RateController       AIMD                     knows: observations
```

Each layer knows only the one beneath it, and each boundary is a question
rather than a type. The scheduler asks *which URL deserves to go next* and
would answer identically if rates were constant, adaptive, or read from a
file. The politeness controller asks *how fast* through a Protocol and
receives a number; whether that number was configured or learned is not
expressible in the answer.

This is also why the switch itself is one line at the composition root, and
why `CRAWLER_RATE_ADAPTIVE=false` reverts to the constant policy with no
other change anywhere. The two modes differ in which object is constructed
and in nothing else.

**`AdaptiveRatePolicy` is deliberately thin.** It contains no arithmetic —
`test_it_holds_no_arithmetic_of_its_own` checks the source for `increase_step`
and `decrease_multiplier` and requires their absence. The port is two methods
with fixed signatures; the controller is a state machine with bounds,
counters, snapshots, and an operational reset. Fusing them would mean either
widening the port every time the controller grew a capability, or hiding a
capability behind a port with no room for it.

### Why the fetcher was not touched

The processor reads what the fetcher already returns. `FetchResult` carries
the status, the headers, and `elapsed_seconds` — everything classification
needs — because the fetching milestone recorded what actually arrived rather
than what it thought a caller would want.

Putting classification in the fetcher would have been the obvious shortcut
and is wrong twice. It would make fetching depend on a congestion controller,
so a fetcher could no longer be tested against a local server without one.
And it would put the mapping from status to meaning in the component least
able to change it: `test_the_fetcher_is_untouched_by_any_of_this` scans the
fetcher's source and requires that `RateFeedback`, `RateOutcome`,
`RateController`, and `record_feedback` all be absent from it.

The mapping therefore lives in exactly one place, and the controller never
sees a status code at all — `test_the_controller_never_reads_a_status_code`
asserts that too. One classifier means no second, subtly different one can
appear the first time something else wants to know whether a site is
struggling.

### What is deliberately not implemented

No prediction, no model, no smoothing, no moving average, no attempt to guess
where a site's limit is from the shape of past responses. Every decision is a
function of the current rate and the observation just received, and
`test_the_next_rate_is_a_function_of_the_current_one` demonstrates it: two
controllers holding the same rate answer identically, whatever different
histories brought them there.

That is a real constraint and it is chosen. A scheme whose behaviour cannot
be read off a table is a scheme nobody can predict at 3am, and prediction
buys convergence speed at the cost of being inexplicable when it converges
somewhere wrong. The whole of the decision is one table in
`RateController.record`.

### Bounds, and why both ends are hard limits

`minimum_requests_per_second` exists because a site that refuses everything
would otherwise drive its rate towards zero, and the domain would stop being
crawled with nothing reporting that it had. A rate of zero is a block, not a
rate. When a domain is pinned at the floor and *still* refusing, the log
record says so with `at_minimum` — that combination is the one worth paging
on, because the crawler has retreated as far as it is permitted to and no
amount of further backing off will help.

`maximum_requests_per_second` exists because politeness is a promise about
the worst case. A site that happens to be fast has not consented to be
crawled arbitrarily hard, and a crawler that treated "it hasn't complained
yet" as permission would be discovering the limit by finding it.

`test_the_rate_never_leaves_the_configured_range` drives 500 adversarial
observations — successes, throttles, timeouts, server errors, client errors
in rotation — and asserts the bound after every single one, rather than
checking the endpoints.

### Measured behaviour

Simulated sites with a known capacity, so there is a right answer to compare
against. A fixed-rate crawler at the shipped default runs against the same
sites, because "AIMD converged" means little without "and the alternative did
not".

| Site capacity | Started at | Responses to converge | Settled rate |
|---|---|---|---|
| 0.5 rps | 1.0 | 1 | 0.41 (83%) |
| 2.0 rps | 1.0 | 40 | 1.46 (73%) |
| 6.0 rps | 1.0 | 220 | 4.55 (76%) |
| 2.0 rps | 0.1 | 85 | 1.45 (73%) |
| 2.0 rps | 8.0 | 2 | 1.46 (73%) |

Converging from above takes two responses and from below takes eighty-five,
which is the asymmetry doing exactly what it is for. The settled rate sits at
roughly three-quarters of capacity rather than at it, because a converged
AIMD rate is a sawtooth: it climbs a step, overshoots, halves, and climbs
again. The mean of that tooth is what the site experiences.

| Site capacity | Adaptive served | Fixed-rate (1.0 rps) served |
|---|---|---|
| 0.5 rps | 562 / 600 (94%) | **0 / 600 (0%)** |
| 2.0 rps | 589 / 600 (98%) | 600 / 600 (100%) |
| 6.0 rps | 597 / 600 (99%) | 600 / 600 (100%) |

The first row is the case that matters: a fixed rate above a site's capacity
does not achieve that rate, it achieves nothing at all, and every request is
spent on a refusal. The last row is the mirror image — the fixed crawler is
perfectly polite and gets a sixth of the throughput available.

| Site capacity | Refused, first 20 | Refused, last 100 | Whole run vs fixed (4.0 rps) |
|---|---|---|---|
| 0.5 rps | 20% | 6% | 40 vs 600 — **93% fewer** |
| 2.0 rps | 10% | 2% | 13 vs 600 — **98% fewer** |

| Site capacity | Adaptive mean latency | Fixed-rate (4.0 rps) |
|---|---|---|
| 0.5 rps | 0.155 s | 1.200 s — 87% slower |
| 2.0 rps | 0.104 s | 1.200 s — 91% slower |

Latency falls as a consequence rather than as a target: an overloaded server
is a slow one, so a crawler that stops overloading it gets faster responses
without ever having latency as a goal.

### Measured cost

The control loop itself is negligible, which is the property that lets it run
on every response without anyone thinking about it:

| | Result |
|---|---|
| One observation, including AIMD | 0.46 µs — ~2.2M/s |
| Rate lookup on the hot path | 0.12 µs — ~8.7M/s |
| First observation for a new domain | 0.74 µs at 10k domains, 0.83 µs at 100k |

The lookup figure is the one that governs, since the crawler asks "how fast
may this domain go" on the way to every request. It is a dictionary read with
a fallback, and it **creates no state** — a domain the crawler has merely
considered costs nothing, and only a domain something has actually been
learned about occupies memory. `test_reading_a_rate_creates_no_state` drives
a thousand lookups and asserts nothing was tracked.

## Failure detection and ownership recovery

The cluster can now act on what it observes. A node that stops publishing is
first suspected, then — if it stays silent — concluded unavailable, at which
point the ring is rebuilt without it and its domains move to the nodes that
remain. When it comes back, the ring is rebuilt again and they move back.

```
MembershipMonitor.observe()          who was there          ← milestone 10
          │
          ▼
FailureDetector.evaluate()           what that means        ← policy
          │  FailureReport
          ▼
OwnershipRebuilder.rebuild()         membership changes
          │
          ▼
   ConsistentHashRing                ownership follows
          │
          ▼
   RoutingService                    routes differently, untouched
```

`RecoveryCoordinator` runs those three steps in order and does nothing else.
The fourth is not a step at all — the router resolves through the same ring
object the rebuilder mutates, so a rebuild changes routing decisions the
moment it completes, with nothing notified and nothing invalidated.

### Why ownership is recomputed instead of migrated

The obvious design hands each of the failed node's domains to a new owner:
work out who should take it, tell them, confirm, record the move. Nothing
here does any of that. Membership changes, every node recomputes the same
ring from it, and ownership follows as arithmetic.

The difference is not a matter of taste.

**A migration protocol needs agreement, and agreement is the expensive
thing.** Moving a domain from A to B means both must concur on when it
moved. If they do not, the domain is briefly owned by both — two nodes
crawling one site, at twice the request rate its politeness settings allow —
or by neither, and it stops being crawled with nothing reporting that it
has. Making two machines agree on the ordering of an event across a network
that drops messages is consensus. That is a large dependency to take on, and
it would be taken on to solve a problem that recomputation does not have.

**Recomputation has no intermediate state to be caught in.** A rebuild is a
set of local ring mutations. A node either holds the old membership or the
new one, and both are complete, self-consistent rings that answer every
domain in the keyspace. There is no half-migrated domain, because there is
no migration — and so no reconciliation, no rollback, and no repair tool.

**Divergence is self-healing rather than corrupting.** Two nodes that
briefly disagree about membership compute different owners for a slice of
the keyspace. The forwarding layer already handles exactly this: an envelope
addressed to a node that believes it belongs elsewhere is answered `409`,
permanently, and the next observation converges them. Disagreement costs a
rejected envelope. Under a migration protocol the same disagreement would
leave two ownership *records* that something has to reconcile.

**And consistent hashing makes the recomputation small.** That is what makes
"just rebuild it" a reasonable answer rather than a brutal one — see below.

The consequence worth stating plainly: **no component in this milestone
moves a domain.** `test_nothing_in_the_rebuilder_migrates_anything` asserts
it against the source rather than trusting it, scanning for `migrate`,
`transfer`, `handoff`, `lease`, and `acquire`.

### How consistent hashing bounds the damage

Rebuilding sounds expensive because it sounds like reassigning everything.
It is not, and the reason is the property milestone 3 was built for: removing
one node from a cluster of *N* moves about `1/N` of domains, and moves them
**only onto surviving nodes** — never between two nodes that both stayed.

Measured over 20,000 domains:

| Cluster | Removed | Domains moved | Ideal `1/N` |
|---|---|---|---|
| 100 nodes | 1 | 0.91% | 1.00% |
| 1,000 nodes | 1 | 0.10% | 0.10% |

So a node failing in a 100-node cluster disturbs about one domain in a
hundred, and the other ninety-nine are still owned by whoever owned them
before — their frontiers, politeness state, and in-flight work all
untouched. A node returning moves the same slice back, and the assignment is
byte-identical to the one before it left, because the ring is a pure function
of membership. `test_a_returning_node_takes_its_share_back` asserts that
round trip exactly.

This is also why recovery does not need to be careful. Under modulo hashing
the same event would remap ~99% of domains and the cluster would spend the
next hour re-fetching pages it already had; a rebuild would be something to
avoid rather than something to do on every observation.

### Why failure detection is probabilistic

Nothing in this milestone can establish that a node has failed, and the
vocabulary is chosen so that nothing claims to. A node missing from an
observation may be dead, restarting, paused by a long garbage collection,
partitioned away from *this observer*, or entirely healthy behind a
coordination store that timed out.

Those are not merely hard to tell apart; in an asynchronous network they are
formally indistinguishable, which is the result the whole family of consensus
protocols exists to work around. This design does not work around it. It
accepts that every verdict is a bet, and spends its configuration on making
the bet cheap to be wrong about:

- several observations must agree before anything is *said*;
- a further run must agree before anything is *done*;
- wall-clock time must have passed as well, so the answer does not depend on
  how often the cluster happens to look;
- and every conclusion reverses the instant the node is seen again.

Hence `UNAVAILABLE` rather than `DEAD`. The claim the state makes is "this
observer cannot see the node and has stopped waiting" — a statement about
the observer's view as much as about the node. The log record says so
explicitly, in an `interpretation` field, the same way `NodeDisappeared`
does.

### Why suspected and unavailable are separate

The two states exist because a brief absence and a real failure look
identical when they begin, and only one of them should cost anything.

| | `SUSPECTED` | `UNAVAILABLE` |
|---|---|---|
| Means | Absent from enough observations to report | Absent long enough to stop waiting |
| Reversible | Yes, and expected to be | Yes, and expected to be |
| Costs anything | No, by default | The node leaves the ring |
| Log level | WARNING | WARNING, with an explicit non-verdict note |
| Produced by a healthy cluster | Routinely — every deploy | No |

A rolling deploy, a GC pause, a slow store read, a node being restarted:
every one of these produces `SUSPECTED` on a cluster that is working
perfectly. If suspicion moved domains, a cluster would spend its time
reassigning work every time anything restarted — twice per event, once away
and once back — and each reassignment invalidates the politeness state and
in-memory frontier of two nodes.

So the interval between the two thresholds is deliberate slack: a window in
which the cluster has *noticed* and has not yet *acted*, sized so the
ordinary causes pass through it untouched. `unavailable_threshold` must
exceed `suspect_threshold`, and the configuration is rejected otherwise —
the `HEALTHY → UNAVAILABLE` shortcut is unreachable rather than merely
unused, and `test_a_healthy_node_is_never_concluded_unavailable_in_one_step`
asserts it exhaustively over every absence count the policy can be handed.

Whether suspected nodes keep their domains is the one configurable part
(`CRAWLER_FAILURE_KEEP_SUSPECTED_IN_RING`, default `true`), and the trade is
real in both directions:

| | Keeping them (default) | Dropping them |
|---|---|---|
| A transient blip | Nothing moves | ~`1/N` of domains move twice |
| A real failure | Domains idle until the second threshold | Domains move sooner |
| What is lost | Time — work is delayed, never dropped | Nothing, if suspicion is usually right |

Keeping them is the default because the cost is bounded and the alternative
is not: on any network where suspicion is often wrong, dropping trades a
bounded delay for unbounded thrash. Nothing is ever *lost* by waiting — the
frontier entries for those domains stay where they are, and the URLs are
neither dropped nor duplicated.

### The state machine

```
                    observed
   (unseen) ─────────────────────▶ HEALTHY ◀───────────┐
       │                            │  ▲               │
       │ missing ≥ suspect          │  │ observed      │ observed
       │                 missing ≥  │  │               │
       ▼                  suspect   ▼  │               │
   SUSPECTED ◀──────────────────────┘  │           RECOVERED
       │  ▲                            │               ▲
       │  │ observed ─────────────────────────────────▶│
       │  │                                            │
       │ missing ≥ unavailable                         │
       │ AND silent ≥ liveness timeout                 │
       ▼                                               │
  UNAVAILABLE ───────────── observed ──────────────────┘
```

Every edge is one branch of `FailurePolicy.next_state`, which is a pure
function of `(current state, present, missed observations, seconds silent)`
— no history, no per-node storage, no notion of a cluster. That is what lets
the transition table be tested *as a table*, one parametrised case per
documented row, with no snapshots to build and no timeline to simulate.

Three properties the shape guarantees:

**No node is evicted in one step.** The only edge into `UNAVAILABLE` starts
at `SUSPECTED`.

**Recovery is unconditional.** Every "observed" edge leads somewhere healthy,
however long the node was gone. The evidence that a node is publishing again
is direct; the evidence that it had failed was always circumstantial, so it
would be strange for the weaker evidence to outrank the stronger.

**`RECOVERED` is a waypoint, not a destination.** It lasts exactly one
observation and then becomes `HEALTHY`. That is what makes "this node just
came back" something that happens once, rather than a condition somebody has
to remember to clear.

### Two clocks, and why both are needed

A node is missing from an observation if it is absent *or* if its heartbeat
is stale. Presence in the snapshot is necessary and not sufficient, because
the store's TTL is normally generous relative to the publishing interval: a
key can be unexpired while what it holds was written long enough ago that
the node has plainly stopped. Reading key existence alone would wait out the
TTL before noticing, which is a delay nobody chose and nobody can tune. That
is `CRAWLER_FAILURE_HEARTBEAT_TIMEOUT_SECONDS`.

Eviction then needs both an observation count and elapsed wall time
(`CRAWLER_HEARTBEAT_LIVENESS_TIMEOUT_SECONDS` — configured by milestone 10
and reserved for exactly this). Counting observations alone would make the
cluster's patience a function of how often it happens to look: shortening the
monitor interval from ten seconds to one, a change nobody would think of as a
policy change, would cut every timeout by ten. The floor keeps "how long we
wait for a peer" expressed in seconds, which is the unit it is actually
argued about in. On the shipped defaults it never binds — four observations
ten seconds apart is forty seconds against a fifteen-second timeout — and it
exists for the deployments where the interval has been tuned down.

Absence is measured from the node's last *published* heartbeat rather than
from when this detector first noticed it missing, so a detector that starts
up mid-outage does not restart the clock on an absence already in progress.

### The two refusals

A rebuild is the one operation here that can take a working cluster out of
service, so it declines in two situations.

**The local node is never removed.** A node knows it is running; that is the
single liveness fact it does not have to infer. Letting a node evict itself
because its own store read came back short would take a healthy node out of
service on the strength of the least reliable evidence available.

**An empty conclusion is not a conclusion that everyone is gone.** Before the
first observation, and again if a total store outage leaves every peer
concluded unavailable, the participating set is empty. Acting on it would
strip the ring down to this node alone — and on a symmetric partition *every*
node would do the same simultaneously, each claiming the entire keyspace.
That is the split-brain this design otherwise cannot produce, and it would be
produced by the recovery mechanism itself. So the rebuild declines, logs at
WARNING, and leaves the previous ring answering.

The trade-off is stated rather than hidden: if every peer really has died,
this node waits instead of taking over. "All my peers are gone" and "I cannot
see my peers" are the same observation, and the second is far more common.
`RingRebuildResult.skipped_reason` records the refusal, because "the ring was
left alone deliberately" and "the rebuild ran and found nothing to do" are
identical in every other field.

### What a rebuild reports, and the one number that does not exist

`OwnershipRebuilt` carries the nodes added and removed, the resulting cluster
size, the duration, and how many domains changed hands. That last figure
needs a caveat built into the model rather than left to a reader:
**ownership is a pure function over an unbounded keyspace, so "how many
domains moved" has no answer** until someone names the domains they care
about.

So `rebuild()` takes the domains to measure over, and the result reports
`domains_examined` alongside `domains_reassigned`. Zero reassigned out of
zero examined means "nobody asked"; zero out of a thousand means "nothing
moved". Those are very different findings and a single number would conflate
them. The composition root supplies no domains by default, because this
milestone has no registry of the domains a node holds work for — the frontier
is keyed by URL — and inventing an enumeration of it in the composition root
would put crawl knowledge where it does not belong. A deployment with such a
registry passes `recovery_domains` and gets exact counts.

### Why the coordinator drives observation

`RecoveryCoordinator.run_once` calls `MembershipMonitor.observe()` itself
rather than reading `monitor.latest`, and the composition root runs *it* on
the membership loop in place of running the monitor directly.

A detector counting consecutive observations needs each observation counted
exactly once. A recovery loop that polled the latest snapshot on its own
schedule would, if it ran faster than observation, count one observation
several times and reach every verdict early; if slower, it would miss
observations and reach them late. Owning the call is what makes "consecutive
observations" mean what it says. Running both loops would observe twice per
interval and halve the configured patience.

With detection disabled the coordinator still observes and still records its
conclusions — it simply never rebuilds. So the wiring is the same either way,
and `CRAWLER_FAILURE_DETECTION_ENABLED=false` leaves the observation
behaviour of milestone 10 exactly as it was. That is the order a cautious
deployment brings a cluster up in: watch the detector's conclusions for a
while before letting them change the ring.

### Vocabulary: what a node says versus what an observer concludes

`NodeStatus` and `FailureState` look similar and answer opposite questions.

| | `NodeStatus` | `FailureState` |
|---|---|---|
| Who says it | The node, about itself, inside its heartbeat | An observer, about the node |
| Available when the node is silent | No — a silent node declares nothing | Yes; that is the whole point |
| Values | `ACTIVE`, `SUSPECTED`, `DEAD` | `HEALTHY`, `SUSPECTED`, `UNAVAILABLE`, `RECOVERED` |

Merging them would let a node talk itself out of being unavailable, and would
make a verdict indistinguishable from a self-report in a log line. Keeping
them apart is also what lets a node declare `SUSPECTED` about itself —
draining ahead of a planned shutdown — while every observer still holds it
`HEALTHY`, which is exactly the truth in that moment. A node's declaration
never moves the verdict; `test_a_self_declared_status_does_not_move_the_verdict`
pins it.

### Testing without a timeline

Every clock is injected and every observation is driven by the test that
wants it. A node "goes quiet" by having its heartbeat removed from a shared
store, not by anyone waiting out a TTL; a node is suspected after three
observations because the test drove three observations. **There is no timing
assertion anywhere in `tests/test_failure_detection.py`, because there is no
timing.**

Multi-node behaviour runs against real stacks — ring, resolver, ownership
service, router, publisher, monitor, detector, rebuilder, coordinator —
assembled as the composition root assembles them, several of them over one
store. Partitions are simulated by hiding a set of nodes from *readers*
while leaving what they publish untouched, which is the shape of a real
partition and not the shape of a failure: the hidden nodes go on publishing
perfectly, and only one side's view is affected.

The properties asserted across a live cluster are the ones that would matter
in production: nodes converge on the same ring, every domain has exactly one
owner cluster-wide, no domain is orphaned after a removal, a returning node
rejoins and takes its share back, a brief absence never disturbs the ring, a
failed store read concludes nothing and changes nothing, and an isolated node
refuses to strip its own ring.

### Measured cost

Single machine, no store, since recovery deliberately takes no round trip.
The default ring is 128 virtual nodes per physical node.

| | 100 nodes | 1,000 nodes |
|---|---|---|
| Detect (one `evaluate`) | 308 µs | 3.11 ms |
| Ring rebuild, *v*=32 | 334 µs | 3.59 ms |
| Ring rebuild, *v*=128 (default) | 1.19 ms | 16.3 ms |
| Ring rebuild, *v*=512 | 7.14 ms | 111 ms |
| Resolve one domain | 2.45 µs | 3.22 µs |
| Recovery cycle, steady state | 0.54 ms | 5.15 ms |
| Recovery cycle, the eviction (4 cycles) | 4.60 ms | 109 ms |
| Domains moved when one node leaves | 0.91% | 0.10% |

The steady-state figure is the one that governs, because it is what a healthy
cluster pays on every observation forever: a 1,000-node cluster observed every
ten seconds spends about 0.05% of one core knowing who is there and agreeing
that the ring is correct. Eviction costs roughly twenty times a quiet cycle
and happens once per failure.

Ring rebuild is `O(N·V)` — removal filters and re-sorts the whole sorted list
— which is why the virtual-node sweep is reported. Raising the replica count
buys a smoother distribution and is paid for here, at 1,000 nodes: 16 ms at
the default against 111 ms at four times the replicas.

Two costs were found by writing this benchmark and are worth recording,
because both looked negligible in review and were not:

- Reading ring membership through `ring_snapshot()` materialises every
  *virtual* node — 128,000 objects for a 1,000-node ring — and a rebuild
  reads membership twice per observation. `OwnershipService.members()` exists
  to be the cheap door; the snapshot remains the diagnostic one.
- `set(current)` written inside the comprehension that scans `target` is
  rebuilt per element, making the *unchanged* case quadratic in cluster size.
  That alone was 190 ms of the original 195 ms steady-state cycle at 1,000
  nodes.

Both are pinned by source guards in `TestSourceGuards`, since neither is
visible in the behaviour and both would pass every functional test.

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

## Crawl loop orchestration

Every component of `dispatch → fetch → parse → dedup → route` was built,
tested, and wired before this milestone existed. What was missing was the
thing that calls them in order — and the whole design problem was making that
thing *small*, because an orchestrator is exactly where a codebase
accumulates the logic that has nowhere else to go.

### One iteration, and no loop

`CrawlerService.crawl_once()` runs a single turn and returns what happened.
It does not sleep, does not loop, owns no timer, and starts no task; the
module does not import `asyncio` at all, and an AST test fails the build if
any of that changes.

That split is the same one `HeartbeatPublisher` and `HeartbeatScheduler` make,
for the same reason: business logic that sleeps can only be tested by waiting.
The evidence it works is that all 73 tests covering this milestone run on a
synthetic timeline with no timing assertions, including the ones that measure
what the loop waits for.

The service performs no crawl computation either. Normalisation belongs to the
normaliser (reached through the deduplication service and the router, both of
which do it on the way in), duplicate detection to the filter, ownership to
the resolver, ordering to the scheduler, rate to the policy. A rule about
crawling appearing in this file would be a rule in the wrong file, and the
guards check for that too.

### Concurrency is the pool, and only the pool

`CrawlLoop` holds `CRAWLER_MAX_CONCURRENT_FETCHES` workers, each running one
iteration at a time, so at most that many are ever in flight. There is
deliberately **no semaphore** beside it. A semaphore would guard precisely the
invariant the pool size already guarantees, and two mechanisms enforcing one
limit is how they come to disagree — the same argument that keeps ownership
derived from the ring rather than also stored.

### Stopping happens in two stages, because draining needs both

An orderly stop wants *no new work started* well before it wants *work
abandoned*. So `request_stop()` sets an event and workers finish the pages
they are on; the drain phase then closes the inbound endpoint and waits, with
its own bounded timeout, for those to complete; `aclose()` cancels whatever is
left. Collapsing the two would cancel exactly the work the drain phase exists
to preserve, and would make the drain timeout meaningless because there would
never be anything left to drain.

### Failure containment is per stage, and per link

| What fails | Contained how | Why there |
|---|---|---|
| Fetch | Rate controller told; outcome returned | A host that times out is evidence about that host whether or not a body ever arrives |
| Parse | Outcome returned; controller **not** told | The server served the request perfectly well. Reporting a decoding bug as congestion would throttle a healthy site over the crawler's own fault |
| Deduplication | Reported as a *routing* failure | The page was crawled. Only its discoveries were lost, and calling that a failed crawl would make a store blip look like a site that stopped responding |
| One link | Boundary drawn round a single placement | One link to a domain whose owner has no configured address must not cost the other forty-nine on the page |

A failed URL **is requeued**, if the retry policy says so — a budget, a
backoff, and an attempt count, none of them computed here. See
[Retry of failed fetches](#retry-of-failed-fetches). What has not changed is
the containment: a failed retry submission is caught in the same place, on the
same principle, because the page this iteration was working on is already lost
and taking the crawl down over the retry would turn a bounded failure into an
unbounded one.

### Two orderings that are not arbitrary

**The depth limit is applied before deduplication.** Recording a URL as seen
and then discarding it for depth would bar it permanently: the same page
discovered later by a shorter path — the normal case, since the web is not a
tree — would come back "already seen" and never be crawled. Filtering first
costs one comparison per page and keeps the filter a record of what the
crawler actually took on.

**Seeds are recorded in the filter but not filtered by it.** Not filtered,
because a seed is an operator instruction to start here and dropping one
because an earlier run recorded it would make a restarted crawl silently do
nothing — indistinguishable, from outside, from a crawler that failed to
start. Recorded, because the seed is a page like any other and the site links
back to it; leaving it unrecorded makes it the one URL in the crawl that
nothing recognises, so the first page linking home queues it a second time.
The integration tests caught that second half, which is what integration tests
are for.

Seeds enter through `RoutingService` like every other URL, which is what makes
it safe to give every node in a cluster the same seed list: each is queued by
whichever node owns it and handed over by the rest.

### Measured cost

Orchestration only — the fetcher and parser are instant, so nothing here is
network:

| | Result |
|---|---|
| One iteration, 10-link page | 240 µs — 24 µs per link |
| Whole crawl, seed to empty frontier | ~1,280 pages/s, ~12,800 links/s |
| Scaling | Flat from 200 to 2,000 pages |
| 1 / 4 / 16 workers | 1,230 / 1,096 / 1,210 pages/s |

The last row is the one worth reading carefully. With no I/O to overlap, extra
workers cannot increase throughput; what it shows is that they do not *cost*
anything either, which is the property a pool sized for a real network needs.

## Frontier durability

The frontier was in memory from milestone 4 to milestone 14, and every
document said so plainly: a restart discarded queued work, and the shutdown
report counted what it dropped. This milestone changes that and nothing else.

### The queue is not the storage

`DurableFrontier` implements the `Frontier` port and holds a `LocalFrontier`.
Every ordering question — which entry dispatches next, how ageing promotes a
waiting `LOW` URL, whether the queue is full — is delegated to it. Every
change to *what is queued* is separately written to a SQLite journal.

The obvious alternative is a priority queue implemented in SQL, and it is
worse in three separate ways. The ageing formula would exist twice, once in
Python and once in an `ORDER BY`, and the first change to either would make a
restarted crawler dispatch differently from a running one. `peek_candidates`
runs on every dispatch and would become a database round trip. And the
carefully bounded O(limit) k-way merge across three deques would become a
sort over the whole queue.

Delegation gives one ordering, no I/O on the read path, and a journal that only
has to remember *what* is queued and *in what order it arrived*.

### Why SQLite

It is in the standard library, so durability adds no dependency; it is ACID,
so an interrupted write leaves no half-row; WAL means a reader never blocks
the writer; and the file is readable by any `sqlite3` on the machine, which
matters at three in the morning when the crawler is not running. LMDB and
RocksDB are faster and each would add a build dependency for a workload that
is one small row per URL.

The store is **synchronous on purpose**. Running it on a worker thread to keep
the event loop free would introduce a suspension point between
`peek_candidates` and `take`, and the scheduler's inspect-to-consume window —
the property that lets a politeness check hold a rate-limited URL in the queue
rather than putting it back — depends on there being none. A commit at
`synchronous=NORMAL` is a buffered append measured at 86 µs, which is an order
of magnitude below the per-page cost of the crawl it is journalling.

### Which way to be wrong

Writes go to the journal **before** memory, and compensate if memory refuses.
The direction is the whole argument: a journal briefly ahead of memory can at
worst restore a URL that was never really queued, costing one fetch, while a
journal briefly behind loses one that was — and deduplication guarantees
nothing will ever reintroduce it. One failure is invisible, the other is
permanent, so the ordering makes only the invisible one possible.

`clear()` inverts that, for the same reason: memory first, because a journal
holding more than memory does is again the safe direction.

### The two-table problem

A URL handed to a worker is in neither state a single table can express. So
`pending` holds work waiting and `in_flight` holds work dispatched, and `take`
moves a row between them in one transaction — no crash can observe it in both
or in neither.

What is missing is a completion signal. The crawl loop has no such call, and
adding one would be orchestration leaking into storage: the frontier would
have to be told when a fetch finished, which is a fact about crawling, not
about queueing. So `in_flight` is **bounded** instead, keeping the most recent
`in_flight_retention` rows and forgetting older ones, which are certainly
finished.

A crash therefore restores every genuinely in-flight URL plus a bounded number
of already-crawled ones, which are fetched again. That is at-least-once
delivery. For a crawler it is clearly the right trade: fetching one page twice
is invisible, and losing it is not.

### Recovery

At startup, before seeding, `in_flight` is emptied into `pending` in one
transaction and the whole journal is replayed through the ordinary in-memory
`enqueue` in arrival order. Relative dispatch order is therefore exactly what
it was.

Accrued ageing is not preserved: every recovered entry restarts its promotion
clock. Since they all restart together their order relative to one another is
unchanged, and only the absolute wait a long-queued `LOW` URL had already
served is lost. Persisting the cycle counter would fix that by reaching into
the in-memory frontier's private scheduling state, which is not a trade worth
making for a counter that resets at most once per restart.

Recovery is idempotent, so a failed startup can be retried without the second
attempt finding an empty queue. It stops at capacity rather than raising: a
node handed a journal larger than its configured frontier starts with what it
agreed to hold.

### Measured cost

| | In memory | Journalled (`normal`) | Journalled (`full`) |
|---|---|---|---|
| Enqueue | 1.6 µs | 86 µs | 479 µs |
| Dequeue | 1.2 µs | 166 µs | 477 µs |
| `peek_candidates(32)` | 87.9 µs | 89.8 µs | — |

The third row is the one that matters architecturally: the read path is
unchanged, because the journal is not on it. Dequeue costs about twice an
enqueue because a dispatch is three statements — select, delete, insert —
where an enqueue is one.

Recovery is ~10 µs per URL (100,000 URLs in 0.96 s) at ~240 bytes per URL.

One thing writing this milestone found: the first version pruned the in-flight
table on **every** take, ordering by `taken_at`, which has no index. That put
an unindexed sort of the whole table on the dispatch path and made dequeue
cost 200 µs — *more* than an enqueue, which made no sense and was the clue.
Pruning by `rowid` (already the primary key, and in take order) and amortising
it to once per retention window cut dequeue to 166 µs and recovery at 100,000
URLs from 1.53 s to 0.96 s.

## Retry of failed fetches

Before milestone 18 a failed fetch was reported and the URL was gone. Not
merely unfetched — *gone*, because deduplication had already recorded it, so
the next page linking to it would be told the URL had been seen. A momentary
DNS failure cost a page permanently. The seam had been reserved since M14 in
`FetchContext.attempt_number`, a field that was always `1`.

### Why the policy is a port and the service asks it

A retry is three decisions — whether, when, and why — and every one of them is
a judgement that could reasonably be made differently: a different backoff
shape, a different budget, a different reading of which statuses are worth
repeating. Judgements that vary belong behind a port, next to AIMD and
consistent hashing, and the crawl orchestrator's job is to carry one out
rather than to make one.

The test that keeps this honest reads `crawler_service.py` with its docstrings
and comments stripped and fails if the word `multiplier`, `max_attempts`,
`base_delay`, or `max_delay` appears in the executable source, or if anything
is raised to a power. A second guard fails if the file names a status code.
Both exist because the natural way to write this feature is a couple of
`if` statements in the failure branch, and that version works perfectly and
puts the retry algorithm in two places within a year.

The policy is **pure**: no clock, no I/O, no state between calls. Everything a
decision needs arrives on the `FetchFailure` it is handed. That is testable
exhaustively with no fixture, and it is the reason the policy cannot leak —
there is no per-URL table to grow.

### Why the attempt count lives on the queue entry

The obvious alternative is a table inside the policy keyed by URL. It is worse
in two independent ways. It dies on restart, which matters more here than it
would elsewhere: the durable frontier's delivery is at-least-once, so a crash
re-dispatches in-flight URLs, and a count that reset would let a permanently
unreachable host be retried from scratch every time the process bounced. And
it is unbounded — precisely the leak shape the eventing milestone warned about
in its handoff.

`QueueEntry.attempt` is bounded by construction, one integer per queued URL,
gone when the URL is. It journals for free, because the journal already
serialises the entry. The field is read back with a default of `1`, so a
journal written by an older build recovers as a set of first attempts, which
is exactly what those entries were; the schema version is deliberately not
bumped, since the field is optional in both directions and an older build
reading a newer journal loses a count rather than refusing the file.

`for_retry()` advances the count and preserves everything else. `discovered_at`
still records when the URL was *first* seen, so queue-age metrics keep
measuring what they were built to measure. Priority is unchanged: promoting a
retry would let one failing domain crowd out healthy work, and demoting one
would bury a URL that is probably fine.

### Why the wait is the politeness controller's

The controller already held every reason a domain waits and applied the
longest of them. A retry backoff is a fourth reason of exactly that shape, so
it went there rather than into a new timer — and the alternative is worth
naming, because it is the version that looks simpler. A per-entry
`earliest_dispatch_at` honoured by the dispatch gate would be more precise:
it would hold the URL rather than the domain. It would also put a new
conditional inside `select()` and `next_wakeup()`, which is the most
invariant-sensitive code in the system, for a gain that does not justify the
risk.

Two consequences follow, and both are deliberate rather than tolerated.

**The backoff is a floor, not a schedule.** A retried entry re-enters at the
back of its priority class, so it is attempted *no sooner than* the deadline
rather than at it. "No sooner than" is the promise a backoff actually needs to
make.

**The whole domain is held, not just the URL.** This is the same call
`Retry-After` already made, and it is defensible on the merits: a host that
just timed out is evidence about the host, which is exactly why the failure is
already reported to the rate controller.

The fourth brake is held in its own field rather than reusing
`retry_after_until`, because one is the site's instruction and the other is
this crawler's decision, and a backoff must never be able to shorten a
deadline the site set for itself. Registration **extends** rather than
replaces: a domain failing repeatedly is asking to be left alone for longer,
and a later registration that moved the deadline earlier would let a flurry of
failures reduce the wait.

The backoff is registered **before** the entry is resubmitted, and the order
is load-bearing under concurrency. A worker running beside this one could
otherwise peek the requeued entry and dispatch it in the window between the
two calls, retrying a URL that had just failed with no wait at all. The cost
of this order is that a submission which then fails leaves a domain briefly
held for a retry that never happened — a few seconds of extra politeness
towards a host that has just failed, which is not a cost worth reordering for.

### Why a retryable status ends the iteration

A `503` used to flow into the parser and produce a `COMPLETED` outcome with
zero links. That was never right and it was harmless until retries existed;
now it decides whether the page is ever fetched. A status the policy calls
transient short-circuits before the parse and produces `FETCH_FAILED`
carrying the status code, so `fetched` and `failed` are both true of it: a
response arrived and it was not usable.

The two failure shapes are reported differently and then treated alike. An
exception publishes `FetchFailed`, because nothing arrived. A `503` publishes
`FetchCompleted` carrying its status, because the transfer completed and
saying otherwise would be false. Both then reach the same decision, because
the crawl is in the same position either way.

Deciding whether a response counts as a failure at all is a *second* question
the port has to answer — `is_transient_status` — and it is asked earlier than
`decide`, on every response rather than on every failure. Answering it at the
call site would be the retry algorithm leaking one layer up, so the port
carries both. It returns `False` for everything when retrying is switched off,
which is what makes a node with `CRAWLER_RETRY_ENABLED=false` behave exactly
as one did before this milestone, `503`s included.

### What is not retried, and why

`404`, `403`, `410` — answers about the resource. A redirect loop and an
oversized body — properties of the site's configuration, which the next
attempt will find unchanged. A parse failure — the bytes that would not parse
are the bytes that will arrive again. A routing failure — the page was already
crawled successfully and only its discoveries were lost. A robots denial —
nothing failed.

The distinguishing question in every case is whether another request could
plausibly produce a different answer. Where it could not, retrying costs a
request to reach the same conclusion.

### The counters, and why the loop keeps them

The retry figures live on `CrawlProgress` rather than on the policy, because
the loop is the only thing that sees *both* halves. A policy can report how
many retries it ordered and can never know whether any of them worked. The
pair worth watching together is `retry_successes_total` against
`retries_exhausted_total`: the first is the feature working, the second is
requests spent to conclude a host is down. A node where the second grows and
the first does not is paying `max_attempts` times over for every failure and
recovering nothing.

`retry_queue_depth` is derived — scheduled minus attempted, clamped at zero —
rather than counted, because those two are the only figures anything observes
and a third counter maintained separately could disagree with both.

### Costs

| | Result |
|---|---|
| Retry decision, transient status | 0.92 µs |
| Retry decision, permanent status | 0.80 µs |
| Retry decision, jittered | 1.14 µs |
| Transient-status check | **0.10 µs** |
| Register a backoff | 0.79 µs |
| Gate check, backoff outstanding | 0.27 µs |
| Gate check, no backoff (the ordinary case) | 0.53 µs |

The status check is the row that matters, because it is the only one on the
*successful* path — every response that arrives is asked. A tuple membership
test against seven entries, and the figure is recorded to keep it that way.
The decision itself is paid once per failed fetch, which has already spent a
network timeout, so a microsecond there is not a number anyone need think
about.

The gate check being *cheaper* with a backoff outstanding is not a mistake: an
outstanding deadline returns before the token bucket is consulted.

The bound is the figure the milestone exists for. At the default budget a
permanently dead host costs **3 requests and 2.5 s of backoff**, and at
`max_attempts=10` it costs 10 requests and 171 s. Finite either way, which is
the property that separates a retry from a retry loop.

## Canonical URL handling

A page may declare `<link rel="canonical" href="…">` to say "the real address
of this content is over there". The parser has recorded that tag since
milestone 11 and nothing acted on it until milestone 20, and the four-milestone
delay was not an oversight. This is the one input to the crawler that is
**wholly attacker-controlled and asks to be believed**, and the obvious
implementation is a denial-of-crawl vulnerability.

### The threat model

Four threats, in descending order of how much they matter.

**T1 — Deduplication poisoning.** *Critical.* The natural implementation is to
treat the declared URL as the deduplication key for the page just fetched: the
crawler has this content, so record the canonical form as seen. That hands any
page on the internet the ability to record an **arbitrary** URL as seen. The
seen-URL filter is a Bloom filter, shared cluster-wide, and it **cannot
delete** — so a single tag bars a single URL from the crawl permanently, and a
page serving a rotating canonical bars as many as it is asked for. No amount
of later cleanup recovers it; the filter has no remove operation and cannot be
given one without losing the property that makes it cheap.

**T2 — Frontier injection.** *Low.* An unconditionally honoured claim lets a
page introduce one arbitrary URL into the crawl. This is the same channel
`<a href>` already is, at one URL per page instead of fifty — a *narrower*
channel than the one the crawler already accepts by design.

**T3 — Ownership and politeness evasion.** *Low.* A cross-host claim would move
work onto another node's ring position and another domain's rate bucket. Both
subsystems handle it correctly already; it is listed because it is the threat
people expect to be the important one, and it is not.

**T4 — Canonical cycles.** *Nil, given the design.* Two pages naming each other
would spin if claims were chased transitively.

### The rule

One sentence governs the whole feature:

> **A canonical claim may only affect URLs on the host that made it.**

This is defensible because a site can *already* control which of its own URLs
get crawled — `robots.txt`, `nofollow`, and HTTP redirects all do it.
Honouring a same-host claim grants no authority the site did not already have.
Honouring a cross-host claim grants authority over **someone else's**
resources to whoever can publish a tag, and no configuration should be able to
make that trade.

**The rule is a security boundary and is deliberately not configurable.**
`CRAWLER_CANONICAL_ENABLED=false` removes the feature; there is no setting
that keeps it and relaxes the boundary. A dangerous option that exists is an
option that eventually gets set — by someone chasing coverage who did not read
this section.

`CanonicalConfig` has exactly one field, and `test_the_boundary_has_no_configuration`
fails the build if a second appears.

### Host, not origin

Equality is on the **host** alone; scheme and port may differ. Requiring a full
origin match would refuse the commonest honest claim on the web — an `http`
page naming its `https` self mid-migration — while adding no safety, because
ownership and politeness both key on the host. No public-suffix list is used
and none is wanted: `a.example.com` and `example.com` are different hosts, and
a claim across them is refused. The conservatism runs in the direction that
costs coverage rather than the direction that costs safety.

### Why it is a port

`CanonicalPolicy` is **synchronous and pure** — two URLs in, a verdict out; no
I/O, no clock, no state between calls, nothing held per page or per host.
That is not tidiness. It is what lets a reader establish the security property
by reading one function, with no cache to reason about and no ordering that
could change an answer. `test_the_policy_module_is_short_enough_to_read` fails
the build if the module grows past forty statements, on the grounds that a
boundary nobody can hold in their head is a boundary nobody is checking.

### Where an honoured claim goes

Exactly where a discovered link goes, through exactly the same calls:

```
canonical claim ──▶ policy ──▶ honoured ──▶ deduplicate ──▶ resolve owner
                       │                                          │
                    rejected                                   frontier
                       │
                  counted, logged, published — and nothing else
```

There is **no canonical pipeline**, and no path from a claim to the frontier
that skips deduplication. Three consequences follow, and each is a property
rather than a hope:

- **Cycles terminate.** A claim is never chased. `A` naming `B` while `B` names
  `A` ends the first time the filter is asked.
- **An honoured claim never forwards.** Same host means the same `DomainName`,
  the same ring position, and therefore the node that fetched the page. This
  falls out of the rule; nothing asserts it in the placement code.
- **The link counters stay honest.** The claim is placed *beside* the page's
  links rather than folded into them, so `discovered ≥ accepted ≥ routed +
  forwarded` still holds. The parser found the links; it did not find this.

### `nofollow` withholds the canonical too

A canonical is an identity claim rather than a link the page invites the
crawler to follow, so there is a real argument for treating the two
differently. It was not taken. A page that asked for none of its outbound
references to be taken up, and then had one taken up, has had a directive
leak — and leak-free is worth more than the distinction.

### What is *not* done, and why

The claim is **not** applied retroactively to the page that made it. The source
URL was fetched and is already recorded as seen, and the filter cannot unsee
it. So an honoured claim does not "replace" anything: it adds one URL to the
crawl and is reported on the outcome. `noindex` remains recorded and acted on
nowhere, for the reason it always was — this crawler maintains no index.

The parser is untouched. It still extracts the tag and still decides nothing,
and `test_the_parser_never_imports_the_canonical_policy` fails the build if
that stops being true. `CrawlerService` compares no hosts, guarded by an AST
check over its executable source.

### What it costs

**9.1 µs per page** at a realistic mix of claims, because the overwhelming
majority name the page itself and that is the cheapest branch (8.9 µs; same
host 12.5 µs; cross host 13.7 µs). Against a fetch measured in tens of
milliseconds, that is roughly a ten-thousandth of the work of retrieving the
page the claim is about.

A *rejection* costs **54 µs**, and almost all of it is the log record rather
than the comparison — deliberately, since a refusal is the one branch an
operator needs to be able to see. Rejections are rare enough that this is
irrelevant, and it is recorded here so a host emitting them in volume is
diagnosed as what it is.

## Network egress, and the address guard

The crawler's frontier is filled from page content. That makes *which address
does this URL reach?* a question an attacker gets to influence, and answering
it carelessly turns a crawler into a request proxy onto the network it runs
in. The full operator-facing treatment is in
[Deployment.md](Deployment.md#network-egress); what belongs here is why the
check sits where it does.

**On the resolved address, never on the URL text.** `http://localhost/`,
`http://127.0.0.1/`, and `http://ordinary-name.example/` whose A record points
at `127.0.0.1` are the same request, and only the last is invisible to a
string check. A guard that inspected URLs would be a guard that stops the
attacker who did not try.

**Two halves, because aiohttp has two paths.** The connector resolves
hostnames through a resolver — which a wrapper can filter, and which is
consulted on every redirect hop, so the guard survives redirection without the
fetcher knowing redirects exist. But a host that is *already* an IP literal
short-circuits the resolver entirely, so the fetcher checks those itself,
before the request and again for every hop the response records. Neither half
is sufficient and the seam between them is tested.

**`ipaddress.is_global` decides.** The named categories — loopback, private,
link-local, multicast, unspecified — exist to *explain* a refusal in a log
line, not to make it. Hand-rolling the ranges would be a second, worse answer
that drifts from the standard library's as the registries change.

**It is not configurable per range.** One switch, off by default. An operator
crawling their own network wants the guard gone; a partial exemption is a
boundary with a shape nobody can hold in their head, and this is the second
security boundary in the codebase to reach that conclusion — the first being
the canonical rule above.

A refusal is a `BlockedAddressError`, which is permanent (retrying reaches the
same answer) and is classified as the crawler's own limit rather than the
site's, so a refused address never slows a domain down.

### The redirect boundary this does *not* close

`robots.txt` is evaluated once, on the dispatched URL, before the fetch. A
redirect to another host is followed without that host's rules being read, and
its politeness bucket and ownership are the original host's too. This is a
**known limitation**, documented rather than fixed in 1.1.0, and the reasoning
is in [Deployment.md](Deployment.md#redirects-and-robotstxt): the exception is
one request and does not propagate, since everything discovered on the
redirected page re-enters the pipeline at the top and is checked normally.
Closing it properly means following hops by hand, which changes timeout
accounting, loop detection, and the meaning of `final_url` — a behavioural
change to the fetch path that does not belong in the same release as a
security fix. `CRAWLER_HTTP_MAX_REDIRECTS=0` is the conservative
configuration and is one setting.

## How future milestones fit

Each subsequent milestone fills in a hole that already has a shape:

| Milestone | Lands in | Implements port(s) | Core changes needed |
|---|---|---|---|
| ~~Redis coordination~~ ✅ | `infrastructure/persistence` | `RingMembershipRepository`, `HeartbeatRepository`, `RateRepository` | port vocabulary aligned; `HashRingConfig`/`RedisConfig` extended |
| ~~URL execution pipeline~~ ✅ | `infrastructure/scheduling`, `application` | `Frontier` | `ForwardingEnvelope`/`FrontierSnapshot` models, `FrontierConfig`, normalisation |
| ~~Frontier persistence~~ ✅ | `infrastructure/persistence` + `infrastructure/scheduling` | implements the existing `Frontier` port; `FrontierRepository` remains unused and is now redundant | `FrontierConfig` gains four durability settings |
| ~~Consistent hashing~~ ✅ | `infrastructure/hashing` | `HashRing`, `OwnershipResolver` | ports refined, `VirtualNode`/`RingSnapshot` models added |
| ~~Heartbeats & cluster observation~~ ✅ | `application` + `infrastructure` | uses `HeartbeatRepository` | `MembershipSnapshot`, heartbeat gains status and version, observation events, `monitor_interval_seconds` |
| ~~Bloom filter / deduplication~~ ✅ | `infrastructure/persistence` | `BloomRepository` | `URLFingerprint`, `BloomSnapshot`, port replaced by atomic `check_and_add`, dedup events |
| ~~Failure detection & ownership recovery~~ ✅ | `application` | none — consumes `HashRing` through `OwnershipService` | `FailureState`, `FailureReport`/`NodeFailureRecord`/`FailureTransition`, `RingRebuildResult`, `RecoveryCycle`, `FailureDetectionConfig`, five recovery events |
| ~~Local politeness engine~~ ✅ | `infrastructure/scheduling` | `DispatchGate` | `PolitenessSnapshot` model, `Clock`, `dispatch_lookahead` |
| ~~Adaptive rate control (AIMD)~~ ✅ | `infrastructure/scheduling` | `RatePolicy`, plus a new `RateFeedbackSink` | `DomainRateState`/`RateSnapshot`, `RateFeedback` gained the evidence behind its outcome, six `CRAWLER_RATE_*` dials, three rate events |
| ~~HTTP fetching~~ ✅ | `infrastructure/http` | `Fetcher` | `FetchResult` extended, `HttpConfig`, fetch events |
| ~~HTML parsing & link extraction~~ ✅ | `infrastructure/http` | `Parser` | `ParseResult` model, `RobotsDirective`, parse events |
| ~~Cross-node forwarding~~ ✅ | `infrastructure/network` | `ForwardingTransport`, `EnvelopeRegistry` | `EnvelopeID`, `ForwardingResult`, envelope gains identity and creation time, `ForwardingConfig`, forwarding errors and events |
| ~~Status/monitoring~~ ✅ | `infrastructure/observability` | none — reads existing snapshots | `OperationalCheck`/`CheckReport`/`ReadinessReport`, `ShutdownReport`, `EffectiveConfiguration`, `ObservabilityConfig`, `CheckStatus`/`HealthStatus`/`ShutdownPhase` |
| ~~Crawl loop orchestration~~ ✅ | `application` + `infrastructure/scheduling` | none — consumes `Fetcher`, `Parser`, and a new `RateFeedbackReporter` | `CrawlOutcome`/`CrawlProgress` models, `CrawlStatus`, `CRAWLER_SEED_URLS` |
| ~~Event dispatcher~~ ✅ | `infrastructure/messaging` | new `EventPublisher`/`EventSubscriber`/`EventDispatcher` | `EventDispatchSnapshot`/`SubscriberReport`, `EventingConfig`, six `CRAWLER_EVENTS_*` settings |
| ~~Retry of failed fetches~~ ✅ | `infrastructure/scheduling` + `application` | new `RetryPolicy`, `RetryBackoffSink` | `FetchFailure`/`RetryDecision` models, `QueueEntry.attempt`, `RetryConfig`, seven `CRAWLER_RETRY_*` settings, two retry events |
| ~~Canonical URL handling~~ ✅ | `infrastructure/http` + `application` | new `CanonicalPolicy` | `CanonicalVerdict` model, `CanonicalOutcome` enum, `CanonicalConfig`, three `CrawlOutcome` fields, four `CrawlProgress` counters, two canonical events |

Every roadmap item is now delivered. Future work strengthens what exists —
scalability, reliability, observability, developer experience — rather than
adding crawler capabilities; see `docs/PRD.md` §16 for what remains
deliberately out of scope.

### Production readiness

The operability milestone added no crawler feature and changed no crawl
behaviour. What it added is the surfaces an operator needs, and one design
note is worth recording because it shaped all of them.

**Four surfaces, one vocabulary.** Startup validation, liveness, readiness,
and configuration diagnostics all answer the same shape of question — a named
thing was looked at, an outcome was reached, and there is a sentence about
what was found. They share `OperationalCheck` and differ only in which checks
they run and how a verdict is derived. Four near-identical types would have
meant four renderers and four chances to disagree about what "failed" looks
like.

Two distinctions inside that vocabulary carry most of the weight:

- **`SKIPPED` is not `PASSED`.** A check that did not run has found nothing,
  in either direction. Reporting a node with no peers as *failing* its
  forwarding check would hold it out of service forever; reporting it as
  *passing* would claim evidence nobody gathered.
- **`critical` belongs to the check, not the reader.** Only the check knows
  whether the thing it looked at is something the node cannot work without.
  That one flag is the entire difference between `DEGRADED` and `UNHEALTHY`,
  and therefore between a node being left alone and being restarted.

**Health and readiness are different questions.** A failing liveness probe
restarts the process; a failing readiness probe takes it out of rotation and
leaves it running. The case that forces the distinction is a Redis outage: the
node is degraded — it cannot see peers or deduplicate — and still useful,
because ownership is computed locally rather than looked up. So `/health`
answers `200` for `degraded`. A probe that failed there would restart every
node in the cluster simultaneously, for a fault in a component none of them
contains.

**Shutdown runs outermost-inward**, and the order is the design: stop
generating work, stop accepting it, let in-flight work finish, write out what
must survive, then release what the earlier phases were using. Reversing any
pair breaks the one before it. The only thing this phase must *itself* write
is the node's *heartbeat withdrawal* — everything else is either already in
Redis (the Bloom filter is written through), deliberately per-process
(adaptive rates), or already durable by the time shutdown begins, since
`DurableFrontier` journals on every change rather than at exit. A node running
without durability keeps its frontier in memory and loses it, which is the
documented trade of that configuration rather than a property of shutdown.
Withdrawing turns a
departure peers would have to *detect* into one they simply observe, which is
the difference between rebalancing in one observation and rebalancing after
the full unavailability threshold.

**Metrics read what already exists.** Every number comes from a snapshot some
component produces for its own reasons; nothing is sampled on the hot path,
and no crawl decision depends on whether anyone is scraping. Rates are
exposed as counters rather than pre-averaged gauges, so the averaging window
belongs to whoever is asking rather than being baked in here.

One thing writing this milestone found: the store-backed sources retry with
backoff, which is correct on the crawl path and wrong for a scrape — against
an unreachable Redis the full budget ran to twelve seconds, long enough that
a scraper would give up and retry, piling connections onto a store already in
trouble. Every observability source is now bounded at two seconds, and a
source that exceeds it becomes one recorded error in a report that still
arrives.

The intended end state for each milestone: write the adapter, add its wiring
line to `build_composition_root`, add behaviour methods to the relevant
service. The core contract — models, ports, exceptions, events — should not
need to change shape.
