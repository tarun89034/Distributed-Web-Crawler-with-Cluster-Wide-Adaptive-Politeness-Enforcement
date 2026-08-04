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
 ↓                 (prepared, not sent)
LocalFrontier
 ↓
dispatch  →  Fetcher (later milestone)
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
flakiness. It also leaves the transport genuinely open — HTTP, gRPC, or a
Redis list — without revisiting a single routing decision.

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

**Duplicates are preserved.** Collapsing them is deduplication, which belongs
to the Bloom-filter milestone and must work *across* pages; doing a partial
job here would leave the real mechanism looking redundant while catching only
the easy cases.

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

## The Redis coordination layer

Redis is a **coordination store**, not a database of record and not a
decision-maker. It holds exactly three things:

| Key | Holds | Written by |
|---|---|---|
| `ring:nodes` | Set of **physical** node identifiers — membership only | `RedisOwnershipRepository` |
| `heartbeat:{node_id}` | Latest liveness signal, with a TTL | `RedisHeartbeatRepository` |
| `domain_rate:{domain}` | Token-bucket state, no TTL | `RedisRateRepository` |

Frontier and Bloom storage are deliberately absent; they arrive with their
own milestones.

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
| Frontier + Bloom persistence | `infrastructure/persistence` | `FrontierRepository`, `BloomRepository` | none |
| ~~Consistent hashing~~ ✅ | `infrastructure/hashing` | `HashRing`, `OwnershipResolver` | ports refined, `VirtualNode`/`RingSnapshot` models added |
| Heartbeats & membership | `application` + `infrastructure` | uses `HeartbeatRepository` | none |
| Bloom filter | `infrastructure/persistence` | `BloomRepository` | none |
| ~~Local politeness engine~~ ✅ | `infrastructure/scheduling` | `DispatchGate` | `PolitenessSnapshot` model, `Clock`, `dispatch_lookahead` |
| Adaptive rate control (AIMD) | `infrastructure/scheduling` | `RatePolicy` | none — replaces `ConstantRatePolicy` |
| ~~HTTP fetching~~ ✅ | `infrastructure/http` | `Fetcher` | `FetchResult` extended, `HttpConfig`, fetch events |
| ~~HTML parsing & link extraction~~ ✅ | `infrastructure/http` | `Parser` | `ParseResult` model, `RobotsDirective`, parse events |
| Status/monitoring | `presentation/status` | `StatusReporter` | none (ring visualization already landed here) |
| Event dispatcher | `infrastructure/messaging` | consumes `core.events` | none |

The intended end state for each milestone: write the adapter, add its wiring
line to `build_composition_root`, add behaviour methods to the relevant
service. The core contract — models, ports, exceptions, events — should not
need to change shape.
