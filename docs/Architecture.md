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
| Redis persistence | `infrastructure/persistence` | all repositories | none |
| ~~Consistent hashing~~ ✅ | `infrastructure/hashing` | `HashRing`, `OwnershipResolver` | ports refined, `VirtualNode`/`RingSnapshot` models added |
| Heartbeats & membership | `application` + `infrastructure` | uses `HeartbeatRepository` | none |
| Bloom filter | `infrastructure/persistence` | `BloomRepository` | none |
| Token-bucket rate limiting | `infrastructure/scheduling` | `Scheduler`, uses `RateRepository` | none |
| Fetching & parsing | `infrastructure/http` | `Fetcher`, `Parser` | none |
| Status/monitoring | `presentation/status` | `StatusReporter` | none (ring visualization already landed here) |
| Event dispatcher | `infrastructure/messaging` | consumes `core.events` | none |

The intended end state for each milestone: write the adapter, add its wiring
line to `build_composition_root`, add behaviour methods to the relevant
service. The core contract — models, ports, exceptions, events — should not
need to change shape.
