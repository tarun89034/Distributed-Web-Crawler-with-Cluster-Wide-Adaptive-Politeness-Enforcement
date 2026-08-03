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
| Consistent hashing | `infrastructure/hashing` | `HashRing` | none |
| Heartbeats & membership | `application` + `infrastructure` | uses `HeartbeatRepository` | none |
| Bloom filter | `infrastructure/persistence` | `BloomRepository` | none |
| Token-bucket rate limiting | `infrastructure/scheduling` | `Scheduler`, uses `RateRepository` | none |
| Fetching & parsing | `infrastructure/http` | `Fetcher`, `Parser` | none |
| Status/monitoring | `presentation/status` | `StatusReporter` | none |
| Event dispatcher | `infrastructure/messaging` | consumes `core.events` | none |

The intended end state for each milestone: write the adapter, add its wiring
line to `build_composition_root`, add behaviour methods to the relevant
service. The core contract — models, ports, exceptions, events — should not
need to change shape.
