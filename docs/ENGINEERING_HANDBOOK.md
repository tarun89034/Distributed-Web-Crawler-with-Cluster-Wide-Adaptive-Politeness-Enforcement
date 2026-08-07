# Engineering Continuation & Architecture Handoff (ECAH)

**Project:** Distributed Web Crawler

**Version:** Engineering Handoff v1.0

**Audience:**
Senior Software Engineers, Staff Engineers, Principal Engineers, Claude Code, and future contributors continuing development of this project.

---

# Executive Summary

## Project Overview

This project is a production-oriented distributed web crawler designed to demonstrate modern distributed systems engineering principles rather than simply implementing a crawler.

The project emphasizes:

- Clean Architecture (Hexagonal Architecture)
- Deterministic distributed ownership
- High testability
- Strong separation of concerns
- Production-quality observability
- Fault tolerance
- Operational simplicity
- Maintainability

The primary objective is **engineering quality**, not feature count.

---

# Core Philosophy

Every architectural decision follows one guiding principle:

> A component should have exactly one responsibility and one source of truth.

Examples:

- Ownership is computed—not stored.
- Networking transports data—it never makes routing decisions.
- Parsing extracts information—it never applies crawling policy.
- Scheduling selects work—it never performs work.
- Observation records system state—it never interprets failures.
- Failure detection evaluates observations—it never moves ownership.
- Recovery rebuilds deterministic state—it never migrates data.

---

# Project Scope

The crawler supports:

- Distributed crawling
- Deterministic ownership using Consistent Hashing
- Local scheduling
- Adaptive crawl rates
- Distributed forwarding
- URL deduplication
- HTTP fetching
- HTML parsing
- Cluster membership
- Failure detection
- Automatic ownership recovery

The crawler intentionally prioritizes correctness and architecture over feature breadth.

---

# Project Goals

The project exists to demonstrate:

- Distributed Systems
- Backend Infrastructure
- Systems Programming
- Concurrent Programming
- Network Programming
- Algorithm Engineering
- Production Software Design

It is intended to resemble software that could realistically exist inside an engineering organization rather than an academic demonstration.

---

# Non-Goals

This project is NOT:

- A search engine
- A Google clone
- An AI crawler
- An LLM-powered crawler
- A data analytics platform
- A content indexing system
- A JavaScript rendering crawler
- A browser automation framework
- A distributed queue platform
- A message broker
- A workflow engine

Features outside the crawler's architectural boundaries should not be added.

---

# Current Architecture

The crawler consists of independent subsystems.

Crawler Pipeline

URL Discovery

↓

Parser

↓

Deduplication

↓

Ownership Resolution

↓

Routing

↓

Forwarding

↓

Remote Frontier

↓

Scheduling

↓

Politeness

↓

HTTP Fetch

↓

Repeat

Cluster Management

Heartbeat

↓

Membership Observation

↓

Failure Detection

↓

Recovery Coordination

↓

Consistent Hash Ring Rebuild

↓

Ownership Automatically Updated

The crawler never transfers ownership manually.

Ownership is always recomputed from current cluster membership.

---

# Design Priorities

Architectural priorities are ordered as follows:

1. Correctness
2. Determinism
3. Maintainability
4. Testability
5. Operational Simplicity
6. Performance
7. Feature Count

Performance improvements must never compromise correctness or architectural clarity.

---

# Current Project Status

The project has completed all major architectural milestones.

Implemented:

✓ Core Architecture

✓ Domain Model

✓ Configuration System

✓ Consistent Hash Ring

✓ Redis Coordination

✓ Scheduling

✓ Token Bucket Politeness

✓ Adaptive Rate Control

✓ HTTP Fetcher

✓ HTML Parser

✓ Distributed Forwarding

✓ Bloom Deduplication

✓ Membership Monitoring

✓ Failure Detection

✓ Automatic Recovery

✓ Crawl Loop Orchestration

✓ Frontier Durability & Crash Recovery

✓ Robots Exclusion Enforcement

✓ Event Dispatch & Subscribers

✓ Retry of Failed Fetches

✓ Canonical URL Handling

✓ Production Readiness (container, CI, release process)

All planned crawler capabilities are implemented. The authoritative record of
what exists is `docs/CURRENT_PROJECT_STATE.md`; this chapter records the
architectural shape rather than the progress.

Future work strengthens the existing architecture — scalability, reliability,
observability, developer experience — rather than introducing additional
crawler capabilities.

---

# Guiding Principle

Future development should preserve the following philosophy:

Architecture correctness is always more important than adding another feature.

Whenever a design tradeoff exists, prefer the solution that:

- reduces coupling,
- improves determinism,
- strengthens architectural boundaries,
- and remains understandable to future engineers.
# Chapter 2 — Project Vision & Non-Negotiable Design Philosophy

---

# Purpose

This chapter defines the architectural constitution of the project.

Unlike implementation details, these principles are expected to remain stable throughout the lifetime of the project.

Every future design decision should be evaluated against these principles before implementation begins.

If a proposed feature violates one of these principles, the architecture should be reconsidered rather than the principle being weakened.

---

# Philosophy

The crawler is intentionally designed as a collection of independent systems rather than one large application.

Each subsystem owns exactly one responsibility.

Subsystems communicate through stable interfaces.

Algorithms remain isolated.

Infrastructure remains replaceable.

Business rules never depend on implementation details.

The result is a system that remains understandable even as new functionality is added.

---

# Principle 1

## Ownership is Derived

Ownership must never be persisted.

Ownership must never be transferred.

Ownership must never be synchronized.

Ownership must always be recomputed.

The Consistent Hash Ring is the single source of ownership.

Current cluster membership is the only input required.

Every healthy node independently computes identical ownership.

No coordinator exists.

No leader exists.

No ownership migration protocol exists.

If ownership appears to require synchronization, the design is probably incorrect.

---

# Principle 2

## Redis Stores State

Redis never stores decisions.

Redis stores observable cluster state.

Examples include

- heartbeats
- membership
- rate state
- deduplication state

Redis never determines

- ownership
- scheduling
- routing
- recovery
- failure decisions

Redis is a coordination store.

It is not an authority.

---

# Principle 3

## Networking Transports

Networking never computes.

Networking never schedules.

Networking never performs ownership resolution.

Networking never performs deduplication.

Networking transports immutable messages.

Nothing more.

Routing determines destination.

Transport delivers.

Receiver processes.

These responsibilities must remain independent.

---

# Principle 4

## Observation is Not Interpretation

Observing system state and interpreting system state are different responsibilities.

Membership Monitor answers

"What exists?"

Failure Detector answers

"What does it mean?"

Recovery answers

"What should happen?"

These responsibilities must never be merged.

---

# Principle 5

## Recovery Never Moves Ownership

Ownership is never reassigned manually.

Recovery rebuilds the Consistent Hash Ring using current healthy membership.

Ownership changes automatically.

Recovery never transfers queues.

Recovery never copies ownership tables.

Recovery never coordinates ownership.

Deterministic reconstruction replaces migration.

---

# Principle 6

## Parsing Extracts

The parser extracts information.

The parser never applies policy.

The parser may extract

- URLs
- metadata
- canonical links
- robots directives
- encoding

The parser must never decide

- whether to crawl
- whether to schedule
- whether to ignore
- whether to deduplicate

Extraction and policy remain independent.

---

# Principle 7

## Deduplication Owns Deduplication

Only the deduplication subsystem determines whether a URL has already been observed.

Neither

- parser
- fetcher
- scheduler
- networking
- routing

may perform duplicate detection.

Atomicity belongs entirely inside the deduplication subsystem.

---

# Principle 8

## Scheduling Only Chooses Work

The scheduler determines

"What should execute next?"

The scheduler never

- sleeps
- waits
- performs HTTP
- modifies crawl rates
- computes ownership

Scheduling and execution remain independent.

---

# Principle 9

## Rate Control is Independent

Rate control determines

"How fast should this domain be crawled?"

It does not determine

- crawl order
- ownership
- routing
- parsing

The scheduler asks for a rate.

It never computes one.

---

# Principle 10

## Algorithms Live Behind Interfaces

Algorithms are implementation details.

Public interfaces represent behaviour.

Examples include

- Consistent Hashing
- Bloom Filter
- AIMD
- Token Bucket

Replacing an algorithm should never require changing business logic.

Algorithm implementations remain isolated behind protocols.

---

# Principle 11

## Infrastructure is Replaceable

Business logic must not depend on

- Redis
- aiohttp
- filesystem
- operating system
- serialization library

Infrastructure adapters implement ports.

The application depends only on abstractions.

---

# Principle 12

## Time is Injectable

Business logic never reads system time directly.

Never call

- datetime.now()
- time.time()

inside algorithms.

All time originates from an injected Clock abstraction.

This guarantees

- deterministic tests
- reproducible simulations
- stable benchmarks

---

# Principle 13

## Every Subsystem Owns Its Data

Each subsystem owns its own models.

Subsystems communicate through immutable contracts.

No subsystem reaches into another subsystem's internal state.

Snapshots represent observations.

Commands represent intent.

Mutable shared state should be avoided.

---

# Principle 14

## Explicit is Better than Implicit

Every state transition should be visible.

Examples

Healthy

↓

Suspected

↓

Unavailable

↓

Recovered

Implicit behaviour makes distributed systems difficult to reason about.

Explicit state machines improve correctness.

---

# Principle 15

## Composition Happens Once

Dependency wiring belongs only inside the Composition Root.

No other package should manually construct application dependencies.

Business logic must remain unaware of implementation selection.

---

# Principle 16

## Fail Fast

Configuration errors should stop startup.

Invalid assumptions should throw explicit exceptions.

Silent correction should be avoided.

Incorrect configuration is an operational issue, not business logic.

---

# Principle 17

## Operational Simplicity

The simplest correct design is preferred.

Additional distributed mechanisms require strong justification.

Avoid introducing

- leaders
- consensus
- distributed locks
- unnecessary coordination
- complex synchronization

Deterministic algorithms are preferred whenever possible.

---

# Principle 18

## Correctness Before Performance

Performance optimizations must never weaken correctness.

Optimizations should be introduced only after correctness is established.

Measure first.

Optimize second.

Guessing is prohibited.

---

# Principle 19

## Testability is a First-Class Requirement

Architecture should make testing easier.

If a component cannot be tested in isolation, the architecture should be reconsidered.

Interfaces, clocks, repositories, and algorithms should all support deterministic testing.

Real infrastructure should be preferred over mocks when validating infrastructure behaviour.

---

# Principle 20

## Architecture Over Features

New features must strengthen the architecture.

Features that increase coupling, duplicate responsibilities, or violate subsystem boundaries should be rejected.

The objective is not to build the largest crawler.

The objective is to build the cleanest distributed systems architecture possible.

---

# Engineering Rule

Whenever uncertainty exists, choose the solution that:

- reduces coupling,
- improves determinism,
- strengthens subsystem boundaries,
- improves observability,
- and simplifies future maintenance.

These priorities override convenience and implementation speed.
Never add AI.

Never add LLMs.

Never add PageRank.

Never add JavaScript rendering.

Never violate Hexagonal Architecture.

Never introduce leader election.

Never introduce consensus.

Never store ownership.

Never bypass Protocol interfaces.

Architecture correctness is always more important than adding features.
This conversation is a continuation of a long-running software engineering project.

Treat the attached Engineering Continuation & Architecture Handoff (ECAH) document as the primary architectural authority.

The original PRD defines the product vision.

The ECAH defines the engineering decisions made during implementation.

If the PRD and ECAH differ, follow the ECAH unless explicitly instructed otherwise.

Do not redesign completed architecture.

Continue the project from the current milestone while preserving all documented architectural principles.
# Chapter 3 — System Architecture Blueprint

---

# Purpose

This chapter describes the architectural structure of the Distributed Web Crawler.

Its purpose is to explain:

- how the system is organized,
- how responsibilities are divided,
- how information flows through the system,
- and how future development should preserve these architectural boundaries.

This chapter intentionally focuses on architecture rather than implementation.

---

# Architectural Style

The crawler follows a layered implementation while internally applying Hexagonal Architecture (Ports and Adapters).

These two approaches complement each other.

Layering organizes responsibilities.

Hexagonal Architecture isolates business logic from infrastructure.

The resulting architecture provides:

- clear dependency direction,
- replaceable infrastructure,
- deterministic testing,
- independent evolution of algorithms and adapters.

---

# Architectural Layers

The project is organized into five conceptual layers.

```
Presentation

↓

Application

↓

Core Domain

↓

Ports

↓

Infrastructure
```

Dependencies always point downward toward abstractions.

Infrastructure depends on interfaces.

Business logic never depends on infrastructure.

---

# Layer Responsibilities

## Presentation

Responsible for interacting with operators and external systems.

Examples include:

- CLI commands
- operational endpoints
- health interfaces

Presentation never contains business logic.

Presentation translates external requests into application commands.

---

## Application

Coordinates business use cases.

Application services orchestrate work between independent subsystems.

Application never performs infrastructure operations directly.

Application never contains algorithm implementations.

Responsibilities include:

- workflow coordination
- transaction boundaries
- orchestration
- event publication

Application owns behaviour.

It does not own algorithms.

---

## Core Domain

The Core Domain contains the permanent business model of the crawler.

This layer represents concepts that exist regardless of technology choices.

Examples include:

- identifiers
- value objects
- domain models
- immutable events
- business invariants

The Core Domain must remain completely independent of infrastructure.

If the infrastructure layer is deleted, the Core Domain should still compile.

---

## Ports

Ports define behaviour.

Ports describe:

"What capability is required?"

Ports never answer:

"How is it implemented?"

Every interaction with infrastructure occurs through a Port.

Ports provide long-term architectural stability.

Implementations may change.

Interfaces should rarely change.

---

## Infrastructure

Infrastructure implements capabilities required by the application.

Examples include:

- HTTP
- Redis
- serialization
- persistence
- networking
- scheduling
- hashing

Infrastructure may depend on external libraries.

No other layer should.

---

# Dependency Direction

Dependencies always point inward.

```
Presentation

↓

Application

↓

Core Domain

↑

Ports

↑

Infrastructure
```

Infrastructure implements Ports.

Application consumes Ports.

The Core Domain remains isolated.

Dependency inversion is preserved throughout the project.

---

# Major Subsystems

The crawler consists of multiple independent subsystems.

Each subsystem owns exactly one responsibility.

Subsystem boundaries are considered architectural contracts.

The major subsystems are:

- Configuration
- Ownership Resolution
- Frontier Management (in-memory or journalled, behind one port)
- Scheduling
- Politeness Control
- Adaptive Rate Control
- HTTP Fetching
- HTML Parsing
- URL Deduplication
- Robots Policy
- Canonical Policy
- Retry Policy
- Distributed Forwarding
- Membership Monitoring
- Failure Detection
- Recovery Coordination
- Event Dispatch
- Observability

Three of these are *policies* — Robots, Canonical, Retry — and they share a
shape worth naming. Each answers exactly one question about one input, holds
no crawl state, and is consulted by the orchestrator rather than consulting
it. Robots answers *may this be fetched?*; Canonical answers *may this claim
be believed?*; Retry answers *should this be attempted again, and when?*.
None of them acts on its own answer.

Each subsystem evolves independently.

Subsystems communicate through immutable contracts.

---

# Information Flow

Crawler execution follows a deterministic pipeline.

```
URL

↓

Normalization

↓

Deduplication

↓

Ownership Resolution

↓

Routing

↓

Forwarding

↓

Remote Frontier

↓

Scheduling

↓

Politeness

↓

HTTP Fetch

↓

HTML Parse

↓

Discovered URLs

↓

Repeat
```

Every stage performs one responsibility.

No stage skips another.

No stage duplicates another.

---

# Cluster Control Flow

Cluster management is intentionally separate from crawling.

```
Heartbeat Publication

↓

Membership Observation

↓

Membership Snapshot

↓

Failure Detection

↓

Recovery Coordination

↓

Consistent Hash Ring

↓

Ownership Automatically Updated
```

Crawling and cluster management communicate only where required.

Neither subsystem should absorb responsibilities belonging to the other.

---

# Event Flow

The crawler favors immutable events over mutable shared state.

Subsystems emit observations.

Interested components react.

Events describe facts.

Commands express intent.

Snapshots describe current state.

This distinction should remain consistent throughout the project.

---

# Algorithm Isolation

Algorithms are considered replaceable implementation details.

Examples include:

- Consistent Hashing
- Bloom Filter
- Token Bucket
- AIMD

Each algorithm lives behind a stable interface.

Replacing an algorithm should never require modifying application workflows.

---

# Composition Root

Object construction occurs in exactly one location.

The Composition Root is responsible for:

- dependency wiring,
- implementation selection,
- lifecycle management,
- application startup.

No other subsystem should manually construct dependencies.

Business logic should never instantiate infrastructure.

---

# Architectural Invariants

The following invariants must always hold.

1. Ownership is always derived.

2. Networking never computes ownership.

3. Parsing never applies crawl policy.

4. Scheduling never performs execution.

5. Deduplication owns duplicate detection.

6. Failure detection never rebuilds ownership directly.

7. Recovery never migrates ownership.

8. Infrastructure never contains business rules.

9. Business logic never depends on infrastructure.

10. Every subsystem owns exactly one responsibility.

Violation of any invariant should be treated as an architectural defect rather than an implementation issue.

---

# Load-Bearing Invariants

The invariants above are architectural principles. The ones below are
narrower and harder: properties the *implementation* currently depends on,
each guarded by a test that fails the build. Breaking one is not a style
question, and each entry says what breaks.

- **The inspect-to-consume window has no suspension point.** Nothing between
  `Frontier.peek_candidates` and `Frontier.take` may await I/O, or a
  concurrent dispatcher could consume an entry other than the one it
  inspected. This is why the `DispatchGate` and `EventPublisher` ports are
  synchronous.
- **Application services never sleep, loop, or hold a timer.** Waiting belongs
  to `CrawlLoop` and `HeartbeatScheduler`, both in infrastructure.
- **Core imports no infrastructure**, and `core`/`application` import no
  storage library.
- **A subscriber cannot affect the crawl.** Its exceptions are contained; it
  is never awaited; nothing downstream reads what it did.
- **The frontier journal is per node.** Two nodes on one file would each
  recover the other's URLs and crawl domains they do not own.
- **A canonical claim may only affect URLs on the host that made it.** The
  seen-URL filter is shared and cannot delete, so a cross-host claim taken at
  face value would let one page bar arbitrary URLs from the crawl
  permanently. An honoured claim goes through deduplication and routing like
  any other discovery — never straight into a frontier — which is also why
  canonical cycles terminate. It obeys the depth limit through the same call
  discovered links use.
- **Non-public addresses are refused on the resolved address**, not on the URL
  text. A hostname resolving to a private address is an ordinary DNS
  configuration and an SSRF vector, and it is invisible to any check on the
  string.

---

# Subsystem Responsibilities

Each subsystem answers one question and declines the adjacent ones. The
declines matter as much as the answers.

**Parser** — extracts information; never applies crawl policy; records
`noindex`, `nofollow`, and canonical links and obeys none of them.

**Scheduler** — selects work; never executes work; publishes nothing between
`peek_candidates` and `take`.

**Networking** — transports messages; never computes ownership.

**Robots Policy** — decides *whether* a URL may be fetched; never decides
*when*, which is the Politeness Controller's.

**Canonical Policy** — decides whether a page's `<link rel="canonical">` claim
may be believed; honours one only when it names the host that made it. That
rule is a **security boundary**, not a preference, and is not configurable. It
never places anything itself: an honoured claim is handed back and enters the
crawl as an ordinary discovery.

**Address Guard** — decides whether an address may be connected to at all.
Lives in the HTTP layer, checks the resolved address, and is not the
application's business.

**Politeness Controller** — decides *when* a domain may be contacted; holds
every reason a domain waits and applies the longest of them.

**Event Dispatcher** — carries published facts to subscribers; never lets a
subscriber affect the crawl.

**Infrastructure** — implements Ports; contains no business logic.

**Application Services** — orchestrate workflows; do not implement domain
algorithms; publish events through `EventPublisher` and never subscribe.

**Subscribers** — observe; never act.

---

# Extensibility Strategy

Future features should integrate by extending existing subsystem boundaries rather than bypassing them.

Examples:

A new rate algorithm replaces the existing RatePolicy implementation.

A new hashing algorithm replaces the existing HashRing implementation.

A new persistence backend implements existing repository ports.

A new transport implements the forwarding transport interface.

Architecture remains stable while implementations evolve.

---

# Architectural Success Criteria

The architecture should continue satisfying the following properties throughout the lifetime of the project:

- deterministic behaviour,
- low coupling,
- high cohesion,
- replaceable infrastructure,
- independently testable algorithms,
- explicit ownership,
- observable runtime behaviour,
- operational simplicity.

Architectural consistency is considered more valuable than introducing additional functionality.

---

# Future Contributor Notes

When extending the architecture:

- Do not introduce new dependencies between existing subsystems unless absolutely necessary.
- Extend through existing Ports before creating new ones.
- Prefer adding implementations over changing interfaces.
- Keep algorithms isolated behind stable abstractions.
- Preserve dependency direction at all times.
- If a feature appears to require bypassing subsystem boundaries, reconsider the design before writing code.
- Protect architectural invariants even when implementation shortcuts appear attractive.

The architecture is intentionally conservative. Future work should strengthen it rather than expand it indiscriminately.

# Chapter 4 — Repository & Package Organization

---

# Purpose

This chapter defines the physical organization of the project.

The repository structure is intentionally designed to mirror the architectural boundaries described in previous chapters.

Every directory exists for a specific reason.

Every package owns a specific responsibility.

Future contributors should place new functionality into the appropriate subsystem rather than creating parallel implementations or bypassing existing architectural boundaries.

Repository organization is considered part of the architecture.

---

# Repository Layout

The repository is organized into the following top-level directories.

```
distributed-web-crawler/

├── src/
├── tests/
├── scripts/
├── docs/
├── deploy/
├── .github/workflows/
├── Dockerfile
├── docker-compose.yml
└── pyproject.toml
```

Each top-level directory has a single purpose.

No directory should evolve into a miscellaneous collection of unrelated files.

---

# src/

The `src/` directory contains all production source code.

No documentation, benchmarks, scripts, or test utilities belong here.

The source tree mirrors the architectural layers of the crawler.

```
src/

├── presentation/
├── application/
├── core/
├── infrastructure/
└── bootstrap/
```

---

# presentation/

## Responsibility

Expose the crawler to operators and external systems.

Examples include:

- CLI commands
- Health endpoints
- Readiness endpoints
- Administrative interfaces

Presentation translates external requests into application commands.

Presentation never contains business rules.

Presentation never communicates directly with infrastructure.

All interaction occurs through application services.

---

# application/

## Responsibility

Coordinate crawler use cases.

Application services orchestrate independent subsystems.

Application owns workflows, not algorithms.

Typical responsibilities include:

- scheduling coordination
- routing decisions
- crawl orchestration
- heartbeat publication
- recovery coordination

Application services consume Ports.

Application services never depend on infrastructure implementations.

---

# core/

## Responsibility

Represent the permanent business model.

The Core Domain contains concepts that remain valid regardless of implementation technology.

Examples include:

- value objects
- domain models
- immutable events
- domain exceptions
- identifiers
- business invariants

The Core Domain must remain infrastructure independent.

Deleting every infrastructure adapter should still leave the Core Domain compiling successfully.

---

# infrastructure/

## Responsibility

Implement capabilities required by the application.

Infrastructure owns interactions with external systems.

Typical adapters include:

- Redis
- HTTP
- networking
- hashing
- persistence
- scheduling
- serialization

Infrastructure implements Ports.

Infrastructure never contains business decisions.

---

# bootstrap/

## Responsibility

Own dependency wiring.

Bootstrap is the only location permitted to construct application dependencies.

Responsibilities include:

- implementation selection
- dependency injection
- startup
- shutdown
- lifecycle management

No other package should manually instantiate infrastructure.

---

# tests/

The test suite is **flat**, one module per subsystem, with shared fixtures in
`conftest.py` and per-subsystem builders in `*_support.py` modules.

```
tests/

test_<subsystem>.py     one module per subsystem

*_support.py            builders and fakes shared across modules

conftest.py             fixtures, including Redis backend selection

golden/                 recorded outputs asserted against
```

A flat layout was chosen over a mirror of `src/` because a test module is
named for the *behaviour* it protects rather than the file that implements it,
and several modules deliberately span layers — `test_pipeline.py` drives a
whole crawl iteration through real services. Nesting would have implied an
ownership those modules do not have.

Unit, integration, and architecture tests live side by side in the module that
owns the behaviour. Architecture tests — dependency direction, forbidden
imports, AST guards over specific source files — are grouped in the module of
the boundary they protect, so a contributor breaking a rule reads about it
next to the code that relies on it.

---

# scripts/

Contains engineering tooling: quality-gate runners, the documentation checker,
the golden-file renderer, and the benchmark programs.

Benchmarks live here rather than in a top-level `benchmarks/` directory
because they are development tools that measure a machine, and keeping one
directory for "programs an engineer runs by hand" avoids a second convention
for the same thing. They are named `benchmark_*.py` and are runnable together
via `run_benchmarks.py`.

Benchmarks measure throughput, latency, scalability, and memory usage, are
deterministic whenever practical, and are excluded from the distributed
package. Benchmark code must never become part of production code.

Scripts automate engineering workflows rather than business logic.

---

# docs/

Contains permanent engineering documentation. Every file is Markdown; there
are no subdirectories, so a cross-reference is always a sibling link.

```
docs/

PRD.md                       product requirements
ENGINEERING_HANDBOOK.md      this document — architecture and its rationale
CURRENT_PROJECT_STATE.md     authoritative implementation status
ARCHITECTURE_OVERVIEW.md     the diagrams, in one place
Architecture.md              why each subsystem is built the way it is
Overview.md                  what there is, and how it fits together
Deployment.md                getting a cluster running
Operations.md                metrics, alerts, routine work
Runbooks.md                  one section per fault
FailureRecovery.md           what happens when a node dies
Benchmarks.md                what is measured, and how to read it
Release.md                   release checklist and versioning policy
REPOSITORY_STATISTICS.md     generated — never edited by hand
FINAL_PROJECT_SUMMARY.md     the project, summarised
```

**Session handoffs are not published.** While a milestone is in progress a
single `SESSION_HANDOFF_M<n>.md` records what the last one did and what the
next must not break, and each milestone deletes its predecessor's. They are a
development artefact: a finished repository has none, and `check_docs.py`
tolerates zero while still failing on two.

Documentation should evolve alongside architecture. `scripts/check_docs.py`
is the gate that fails the build when it has not.

**Configuration examples are not kept as files.** Every setting is an
environment variable with a documented default, the full reference lives in
`README.md` and `docs/Operations.md`, and `docker-compose.yml` is the worked
example. A `configs/` directory holding sample files would be a fourth place
for a default to be wrong. Secrets never belong inside the repository.

---

# Package Ownership

Every package owns exactly one responsibility.

| Package | Responsibility |
|----------|----------------|
| presentation | External interaction |
| application | Workflow orchestration |
| core | Business model |
| infrastructure | External systems |
| bootstrap | Dependency wiring |

Responsibilities must never overlap.

If two packages appear to own the same concern, reconsider the architecture.

---

# Extension Strategy

When introducing new functionality:

1. Identify the owning subsystem.
2. Extend the existing package.
3. Reuse existing Ports whenever possible.
4. Avoid creating parallel implementations.
5. Preserve dependency direction.

Creating a new top-level package requires strong architectural justification.

---

# Import Rules

The repository follows strict dependency direction.

Presentation

↓

Application

↓

Core

Infrastructure depends on Ports defined by the application/core.

Business logic never imports infrastructure.

Infrastructure never imports presentation.

Bootstrap may depend on everything because it only performs composition.

---

# Repository Invariants

The following rules should always remain true.

- Business logic lives inside `core/` and `application/`.
- Infrastructure implementations remain replaceable.
- Tests mirror production packages.
- Documentation mirrors architectural evolution.
- Scripts automate engineering tasks rather than business behaviour.
- Benchmark code never becomes production code.
- Dependency wiring occurs only in `bootstrap/`.

Violations should be treated as architectural issues.

---

# Future Contributor Notes

Before creating a new package, ask:

- Does an existing subsystem already own this responsibility?
- Can an existing Port be extended?
- Would this increase coupling?
- Would another engineer intuitively know where this code belongs?

If the answer is uncertain, prefer extending an existing subsystem rather than introducing a new architectural boundary.

Repository organization should make the architecture easier to understand—not more complicated.

Chapter 5

Architectural Boundaries & Dependency Rules

────────────────────────────

Purpose

────────────────────────────

Allowed Dependencies

────────────────────────────

Forbidden Dependencies

────────────────────────────

Subsystem Contracts

────────────────────────────

Dependency Matrix

────────────────────────────

Communication Patterns

────────────────────────────

Extension Rules

────────────────────────────

Examples of Good Changes

────────────────────────────

Examples of Bad Changes

────────────────────────────

Future Contributor Notes
# Chapter 5 — Architectural Boundaries & Dependency Rules

---

# Purpose

This chapter defines how the major subsystems of the crawler interact.

These boundaries are architectural contracts.

They exist to keep the system maintainable, testable, and easy to evolve.

If a future feature appears to require breaking one of these boundaries, reconsider the design before writing code.

---

# Guiding Principle

Each subsystem owns one responsibility.

Subsystems communicate through well-defined interfaces.

No subsystem should assume another subsystem's internal implementation.

The architecture should resemble a collection of cooperating components rather than a single tightly coupled application.

---

# Dependency Direction

The crawler follows a strict dependency direction.

```

Presentation
↓
Application
↓
Core Domain

↑
Ports
↑
Infrastructure

```

Business logic depends on abstractions.

Infrastructure implements abstractions.

No dependency should point in the opposite direction.

---

# Subsystem Boundaries

## Presentation

Owns:

- CLI
- Administrative endpoints
- Health endpoints
- Readiness endpoints

Must never own:

- Business logic
- Scheduling
- Fetching
- Parsing

---

## Application

Owns:

- Workflow orchestration
- Coordination between services
- Event publication

Must never own:

- HTTP implementation
- Redis implementation
- Hashing algorithms

---

## Core Domain

Owns:

- Domain models
- Value objects
- Domain events
- Business invariants

Must never own:

- Network code
- Persistence
- Configuration loading
- Serialization

---

## Infrastructure

Owns:

- Redis
- HTTP
- Persistence
- Networking
- Hashing implementations
- Scheduling adapters

Must never own:

- Crawl policy
- Ownership decisions
- Scheduling decisions
- Business rules

---

# Dependency Matrix

| Component | May Depend On | Must Never Depend On |
|------------|---------------|----------------------|
| Presentation | Application | Infrastructure |
| Application | Core, Ports | Infrastructure implementations |
| Core | Nothing external | Infrastructure |
| Infrastructure | Ports, External Libraries | Presentation |
| Bootstrap | Everything | None (composition only) |

---

# Architectural Firewalls

Certain subsystem boundaries should never be crossed.

## Parser ↔ Scheduler

Parser extracts information.

Scheduler decides execution order.

Keeping them separate prevents crawl policy from leaking into parsing.

---

## Networking ↔ Ownership

Networking transports messages.

Ownership determines destination.

Networking should never calculate ownership.

---

## Parser ↔ Deduplication

Parser discovers URLs.

Deduplication decides whether they are new.

Keeping these responsibilities separate allows deduplication strategies to evolve independently.

---

## Scheduler ↔ Fetcher

Scheduler decides *what* to execute.

Fetcher decides *how* execution happens.

Scheduling should remain independent of network operations.

---

## Failure Detection ↔ Recovery

Failure Detection answers:

> "Is this node unavailable?"

Recovery answers:

> "How should the cluster respond?"

Separating these responsibilities keeps the failure detector purely observational.

---

# Communication Rules

Subsystems should communicate through:

- Ports
- Immutable models
- Domain events
- Application services

Subsystems should never communicate through:

- Shared mutable state
- Cross-package implementation calls
- Global singletons

---

# Common Architectural Smells

The following changes usually indicate architectural drift.

### Parser imports Scheduler

Likely cause:

Policy leaking into extraction.

---

### Networking imports OwnershipService

Likely cause:

Transport taking over routing decisions.

---

### Infrastructure contains business logic

Likely cause:

Responsibilities moving into adapters.

---

### Business logic imports Redis directly

Likely cause:

Ports being bypassed.

---

### Scheduler performs HTTP requests

Likely cause:

Execution leaking into scheduling.

---

# Fitness Checklist

Before merging architectural changes, verify:

- Business logic remains infrastructure-independent.
- Ownership is still derived.
- Parser remains policy-free.
- Networking remains transport-only.
- Infrastructure only implements Ports.
- Algorithms remain behind stable interfaces.
- Dependency direction remains unchanged.
- Composition Root remains the only wiring location.

If any answer becomes "No", revisit the design before merging.

---

# Extension Guidelines

When adding new functionality:

1. Determine which subsystem owns the responsibility.
2. Extend existing interfaces before creating new ones.
3. Prefer adding implementations rather than changing abstractions.
4. Keep responsibilities isolated.
5. Preserve dependency direction.

New code should fit naturally into the existing architecture rather than forcing the architecture to adapt around it.

---

# Future Contributor Notes

Before introducing a dependency between two subsystems, ask:

- Does this subsystem already own the responsibility?
- Can the interaction happen through an existing Port?
- Will this make testing harder?
- Will another engineer expect this dependency to exist?

If the answer is uncertain, reconsider the design.

Architectural boundaries are much easier to preserve than to restore after they have been broken.
# Chapter 6 — Core Domain Model

---

# Purpose

The Core Domain represents the permanent business concepts of the crawler.

Unlike infrastructure or implementation details, these concepts remain valid regardless of programming language, persistence technology, or networking implementation.

The Core Domain is intentionally small, stable, and technology-independent.

If the infrastructure layer were completely replaced, the Core Domain should remain almost unchanged.

---

# Design Philosophy

The Core Domain models *concepts*, not implementations.

Every model should represent something that exists in the problem domain.

Examples include:

- URLs
- Domains
- Nodes
- Crawl Tasks
- Heartbeats
- Ownership
- Failures
- Membership

The Core Domain should never model implementation details such as:

- Redis keys
- HTTP libraries
- Database rows
- JSON payloads
- Network sockets

Those belong to infrastructure.

---

# Types of Domain Models

The crawler primarily uses five categories of models.

## 1. Value Objects

Value Objects represent immutable concepts.

Examples include:

- Node identifiers
- Domain names
- URLs
- URL fingerprints

Characteristics:

- Immutable
- Self-validating
- Equality based on value
- No independent lifecycle

A Value Object should always be valid after construction.

---

## 2. Entities

Entities represent objects with identity that may evolve over time.

Examples include:

- Queue entries
- Heartbeat records
- Crawl state

Characteristics:

- Stable identity
- Mutable lifecycle
- Represent ongoing system state

Identity is more important than current values.

---

## 3. Domain Events

Events describe facts that have already happened.

Examples include:

- URL discovered
- Heartbeat published
- Node suspected
- Ownership rebuilt
- Fetch completed

Events are immutable.

They describe history rather than intent.

---

## 4. Snapshots

Snapshots capture the current state of a subsystem at a specific moment.

Examples include:

- Membership snapshot
- Bloom snapshot
- Rate snapshot
- Ring snapshot

Snapshots are read models.

They are never modified after creation.

A newer snapshot replaces an older one.

---

## 5. Reports

Reports summarize observations or decisions.

Examples include:

- Failure report
- Validation report
- Benchmark report

Reports are generated outputs.

They are not system state.

---

# Modeling Guidelines

When introducing a new model, determine which category it belongs to.

Ask:

- Is it a concept?
- Is it an observation?
- Is it a historical fact?
- Is it current state?
- Is it a generated summary?

Choosing the correct category keeps the model consistent with the rest of the architecture.

---

# Identity

Only concepts that genuinely require identity should have one.

Examples:

- Queue entries
- Forwarding envelopes

Many concepts do **not** require identity.

Examples:

- URLs
- Domain names
- Fingerprints

Avoid introducing identifiers unless they represent a real business concept.

---

# Immutability

The default choice should be immutability.

Mutable models require clear justification.

Immutability improves:

- correctness
- thread safety
- reasoning
- testing

Only long-lived state should evolve over time.

---

# Validation

Models should enforce their own invariants.

Creating an invalid model should fail immediately.

Validation belongs inside the model itself.

Callers should never be responsible for checking whether a model is internally valid.

---

# Business Meaning

Every model should answer a business question.

Examples:

A URL answers:

"What resource should be crawled?"

A Heartbeat answers:

"What did this node report?"

A QueueEntry answers:

"What work is waiting?"

If a model exists only because of a library or implementation detail, it probably belongs outside the Core Domain.

---

# Model Evolution

Adding fields is acceptable when they represent genuine business information.

Avoid adding fields solely for convenience.

If a model begins accumulating unrelated responsibilities, consider introducing a new model instead.

---

# Domain Events vs Commands

Commands express intent.

Examples:

- Crawl this URL.
- Publish heartbeat.

Events describe completed facts.

Examples:

- URL crawled.
- Heartbeat published.

This distinction should remain consistent throughout the project.

---

# Snapshots vs Reports

Although similar, they serve different purposes.

A Snapshot answers:

"What does the system look like right now?"

A Report answers:

"What conclusions were produced?"

Snapshots describe state.

Reports describe analysis.

---

# Architectural Invariants

The Core Domain must remain:

- independent of infrastructure
- independent of external libraries
- immutable by default
- focused on business concepts
- free from transport and persistence concerns

Violating these principles weakens the architecture.

---

# Future Contributor Notes

Before creating a new model, ask:

- Is this a business concept or an implementation detail?
- Which model category does it belong to?
- Can an existing model be extended without losing clarity?
- Does this model remain meaningful if Redis, HTTP, or serialization changes?

If the answer is "no", reconsider whether the model belongs in the Core Domain.
# Chapter 7 — Application Services & Orchestration

---

# Purpose

Application Services coordinate the execution of crawler workflows.

They connect independent subsystems into complete use cases while ensuring that each subsystem remains responsible for only its own domain.

Application Services answer the question:

> "What should happen next?"

They intentionally do **not** answer:

> "How should it happen internally?"

That responsibility belongs to the underlying algorithms and infrastructure.

---

# Design Philosophy

The crawler separates **coordination** from **computation**.

Application Services coordinate work.

Algorithms perform work.

Infrastructure interacts with external systems.

This separation keeps workflows easy to understand while allowing individual algorithms to evolve independently.

---

# Responsibilities

Application Services are responsible for:

- orchestrating workflows
- coordinating subsystem interactions
- enforcing execution order
- publishing domain events
- handling application-level errors
- maintaining workflow consistency

They are **not** responsible for implementing algorithms.

---

# What an Application Service Should Do

A service should resemble a conductor leading an orchestra.

It tells each subsystem when to perform.

It never attempts to play every instrument itself.

Typical workflow:

```
Receive Request

↓

Validate

↓

Invoke Domain Services

↓

Coordinate Results

↓

Publish Events

↓

Return Outcome
```

---

# What an Application Service Should Never Do

Application Services should never contain:

- HTTP logic
- Redis logic
- hashing algorithms
- parsing logic
- scheduling algorithms
- Bloom filter implementation
- AIMD mathematics
- serialization

Those belong elsewhere.

---

# Orchestration Pattern

Most crawler workflows follow the same pattern.

```
Input

↓

Validation

↓

Domain Operation

↓

Infrastructure Interaction

↓

Domain Events

↓

Output
```

Every workflow should remain easy to follow from top to bottom.

---

# Service Communication

Application Services communicate through Ports.

Direct implementation dependencies should be avoided.

For example:

```
Routing Service

↓

Forwarding Port

↓

HTTP Transport
```

The Routing Service should never know how forwarding is implemented.

---

# Service Boundaries

Each Application Service should own one use case.

Examples include:

- ownership resolution
- routing
- crawl coordination
- heartbeat publication
- recovery coordination
- deduplication workflow

If a service begins coordinating unrelated workflows, it should probably be split.

---

# Stateless by Default

Application Services should be stateless whenever practical.

Persistent state belongs to repositories.

Algorithmic state belongs to algorithms.

Configuration belongs to configuration models.

Stateless services are easier to:

- understand
- test
- replace
- parallelize

---

# Error Handling

Application Services should translate lower-level failures into meaningful application outcomes.

Infrastructure-specific exceptions should not leak into business workflows.

The rest of the application should not need to understand implementation details of external libraries.

---

# Event Publication

Application Services publish domain events after successful business operations.

Events communicate facts.

They should never be used to trigger hidden business logic.

Application workflows should remain explicit and readable.

---

# Transactions

Each service should complete one logical unit of work.

Avoid spanning unrelated workflows within a single transaction.

Smaller, well-defined workflows improve:

- reliability
- observability
- recovery

---

# Dependency Guidelines

Application Services may depend on:

- Core Domain
- Ports
- Value Objects
- Domain Events

Application Services must never depend directly on:

- Redis
- HTTP libraries
- serialization frameworks
- networking implementations
- persistence implementations

Those remain behind Ports.

---

# Common Architectural Smells

The following usually indicate that orchestration responsibilities are drifting.

### Service contains hashing logic

Algorithms are leaking into orchestration.

---

### Service opens HTTP connections

Infrastructure responsibilities have moved into the Application layer.

---

### Service manipulates Redis directly

Ports are being bypassed.

---

### Service grows excessively large

Multiple workflows are likely being combined.

---

### Service depends on many unrelated components

Responsibilities may not be clearly defined.

---

# Architectural Fitness Checklist

When reviewing an Application Service, verify:

- The workflow is easy to read from top to bottom.
- Every algorithm is delegated.
- Infrastructure is accessed only through Ports.
- Business rules remain inside the Core Domain.
- Error handling is explicit.
- Responsibilities remain focused.

If any of these become difficult to verify, the service should probably be refactored.

---

# Future Contributor Notes

When creating a new Application Service:

1. Start by describing the workflow in plain language.
2. Delegate computation to existing domain services whenever possible.
3. Keep orchestration explicit.
4. Resist the temptation to "just add a little logic."
5. If a service starts implementing algorithms, move that logic into the appropriate subsystem instead.

A good Application Service should read almost like a high-level description of the business process it coordinates.
# Chapter 8 — Infrastructure & External Systems

---

# Purpose

The Infrastructure layer connects the crawler to the outside world.

Its responsibility is not to implement business rules.

Its responsibility is to provide concrete implementations of capabilities required by the application.

Infrastructure exists because software must eventually interact with external systems.

The rest of the architecture should not need to know how those interactions occur.

---

# Design Philosophy

Business logic should describe **what** needs to happen.

Infrastructure determines **how** it happens.

Examples:

The application asks to store a heartbeat.

Infrastructure decides how that heartbeat is persisted.

The application requests a page.

Infrastructure decides how HTTP is performed.

The application requests ownership lookup.

Infrastructure decides how data is retrieved.

Business behaviour should remain identical even if every infrastructure implementation changes.

---

# Responsibilities

Infrastructure is responsible for interacting with:

- network transports
- persistence
- configuration sources
- operating system resources
- external libraries
- serialization
- scheduling mechanisms

Infrastructure owns implementation.

It never owns business policy.

---

# Ports and Adapters

Infrastructure implements Ports defined by the application.

A Port describes a required capability.

An Adapter provides that capability.

For example:

```
Application

↓

Repository Port

↓

Redis Adapter
```

Replacing Redis should only require replacing the adapter.

The Port remains unchanged.

---

# Replaceability

Every infrastructure implementation should be considered replaceable.

Examples include:

- persistence engine
- transport protocol
- HTTP client
- serialization format
- scheduling backend

Replacing any of these should require minimal changes outside Infrastructure.

---

# External Libraries

External libraries belong exclusively inside Infrastructure.

The Core Domain should remain unaware of:

- Redis clients
- HTTP clients
- JSON libraries
- compression libraries
- operating system APIs

This keeps business logic independent of technology choices.

---

# Configuration

Configuration determines how Infrastructure behaves.

Configuration should never determine business rules.

Examples:

Configuration may define:

- connection timeouts
- retry limits
- server addresses
- pool sizes

Configuration should not redefine architectural behaviour.

Business rules belong in code.

---

# Resource Lifecycle

Infrastructure owns the lifecycle of external resources.

Examples include:

- opening connections
- connection pooling
- graceful shutdown
- cleanup
- retry mechanisms

Application Services should never manage infrastructure resources directly.

---

# Error Translation

Infrastructure should translate implementation-specific failures into application-level errors.

External library exceptions should not escape Infrastructure.

This prevents the rest of the application from becoming coupled to implementation details.

---

# Observability

Infrastructure should expose useful operational information without embedding monitoring concerns into business logic.

Examples include:

- latency
- connection failures
- retry counts
- resource utilization

Business workflows remain focused on behaviour rather than operational details.

---

# Dependency Rules

Infrastructure may depend on:

- Ports
- external libraries
- operating system APIs
- networking
- persistence frameworks

Infrastructure must never depend on:

- Presentation
- Application workflows
- business policy

The dependency direction remains unchanged.

---

# Common Architectural Smells

The following usually indicate that Infrastructure responsibilities are expanding incorrectly.

### Redis contains business decisions

Business policy has leaked into persistence.

---

### HTTP client decides crawl behaviour

Infrastructure is determining application policy.

---

### Business logic imports external libraries

Ports have been bypassed.

---

### Application constructs infrastructure objects

Composition Root responsibilities have been violated.

---

### External library types appear in business APIs

Implementation details are leaking through architectural boundaries.

---

# Architectural Fitness Checklist

When reviewing Infrastructure:

- Every implementation exists behind a Port.
- External libraries remain isolated.
- Business logic does not import infrastructure.
- Infrastructure contains no business rules.
- Resource lifecycle is managed centrally.
- Errors are translated into application concepts.

If any of these checks fail, revisit the boundary before adding new functionality.

---

# Future Contributor Notes

Before introducing a new external dependency, ask:

- Does an existing adapter already provide this capability?
- Can this implementation satisfy an existing Port?
- Will business logic remain unaware of the new technology?
- Can the implementation be replaced in the future?

If replacing the dependency would require changes throughout the codebase, the architectural boundary is probably too weak.

Infrastructure should absorb technological change so that the rest of the crawler does not have to.
# Chapter 9 — Crawler Execution Pipeline

---

# Purpose

This chapter describes how work moves through the crawler during normal operation.

Rather than documenting individual components, this chapter explains the complete execution lifecycle of a crawl request.

Understanding this pipeline is more important than understanding any single subsystem.

The crawler is intentionally designed as a sequence of small, independent stages.

Each stage performs one responsibility before passing work to the next stage.

No stage performs multiple unrelated responsibilities.

---

# Design Philosophy

The crawler behaves like a processing pipeline.

Each stage receives work.

Performs exactly one task.

Produces output.

Hands the result to the next stage.

```
Input

↓

Transform

↓

Validate

↓

Route

↓

Execute

↓

Discover

↓

Repeat
```

Every stage should remain replaceable without affecting the rest of the pipeline.

---

# Pipeline Overview

The complete execution pipeline is:

```
Discovered URL

↓

Normalization

↓

Deduplication

↓

Ownership Resolution

↓

Routing

↓

Forwarding (if remote)

↓

Frontier

↓

Scheduling

↓

Rate Limiting

↓

HTTP Fetch

↓

Parsing

↓

New URLs

↓

Repeat
```

Each stage has a clearly defined responsibility.

---

# Stage 1 — URL Discovery

The pipeline begins when a URL enters the system.

A URL may originate from:

- seed configuration
- parser output
- redirected page
- recovered work

At this point, the crawler has not yet decided whether the URL should be crawled.

It only knows that a URL exists.

---

# Stage 2 — URL Normalization

Normalization converts equivalent URLs into a canonical representation.

Examples include:

- hostname normalization
- default port handling
- path normalization
- fragment removal

Normalization ensures that logically identical URLs are treated consistently throughout the crawler.

No crawling decisions occur during this stage.

---

# Stage 3 — Deduplication

The normalized URL is checked against the distributed deduplication system.

Possible outcomes:

- new URL
- previously observed URL

Deduplication owns this decision.

No other subsystem should determine whether a URL has already been processed.

Duplicate URLs leave the pipeline here.

New URLs continue.

---

# Stage 4 — Ownership Resolution

The crawler determines which node owns the URL.

Ownership is derived using the current Consistent Hash Ring.

No ownership tables exist.

Every node independently computes the same result.

Possible outcomes:

- local ownership
- remote ownership

---

# Stage 5 — Routing

Routing determines where the URL should go.

If ownership is local:

→ continue locally.

If ownership is remote:

→ create a forwarding request.

Routing determines the destination.

It does not perform transport.

---

# Stage 6 — Distributed Forwarding

Forwarding delivers work to the owning node.

Forwarding is transport only.

It does not:

- recompute ownership
- modify URLs
- change scheduling

Delivery completes the routing decision.

---

# Stage 7 — Frontier

The owning node places accepted work into its local frontier.

The frontier represents pending crawl work.

The frontier owns ordering.

It does not own execution.

---

# Stage 8 — Scheduling

The scheduler selects the next crawl task.

Selection considers:

- priority
- fairness
- availability

The scheduler never:

- performs HTTP
- waits
- sleeps
- changes crawl rate

Its only responsibility is selecting work.

---

# Stage 9 — Rate Limiting

Before execution, the selected task passes through crawl politeness.

The rate controller determines whether execution may proceed.

Rate limiting protects remote servers.

Scheduling remains unchanged.

---

# Stage 10 — HTTP Fetch

Infrastructure retrieves the requested resource.

Fetching performs network communication only.

It does not:

- parse content
- discover links
- update ownership

Fetching produces a Fetch Result.

---

# Stage 11 — Parsing

The parser extracts structured information from the fetched content.

Typical outputs include:

- discovered URLs
- metadata
- canonical references

The parser extracts information.

It does not determine crawl policy.

---

# Stage 12 — Pipeline Restart

Every newly discovered URL becomes input to the same pipeline.

No special cases exist.

Every URL follows identical processing stages.

This consistency keeps the crawler deterministic and easy to reason about.

---

# Pipeline Invariants

The following must always remain true.

- URLs are normalized before deduplication.
- Deduplication occurs before ownership resolution.
- Ownership is resolved before routing.
- Routing completes before scheduling.
- Scheduling completes before HTTP execution.
- Fetching completes before parsing.
- Parsing never bypasses deduplication.

Violating this ordering changes crawler behaviour.

---

# Failure Behaviour

A failure in one stage should not corrupt another stage.

Examples:

- Fetch failures should not invalidate scheduling.
- Parser failures should not affect ownership.
- Transport failures should not change deduplication.

Each stage handles its own concerns.

Recovery occurs through explicit workflows rather than hidden side effects.

---

# Observability

Each stage should expose useful operational signals.

Examples include:

- URLs accepted
- duplicates filtered
- ownership decisions
- forwarded requests
- frontier depth
- scheduling latency
- fetch latency
- parser throughput

These measurements should improve understanding of the system without changing its behaviour.

---

# Future Contributor Notes

When adding new functionality to the crawler pipeline:

- Identify the correct stage.
- Extend that stage rather than creating shortcuts.
- Preserve the existing execution order.
- Avoid introducing stages that perform multiple responsibilities.
- If a feature appears to belong to several stages, reconsider the design before implementing it.

The crawler is intentionally built as a linear processing pipeline.

Keeping that pipeline simple is one of the primary reasons the architecture remains understandable.
# Chapter 10 — Cluster Coordination Pipeline

---

# Purpose

This chapter describes how crawler nodes cooperate to form a single distributed system.

Unlike the crawl execution pipeline, which processes URLs, the cluster coordination pipeline maintains a consistent view of cluster health and ownership.

Its responsibility is to ensure that every node independently reaches the same conclusions about the state of the cluster.

No central coordinator exists.

No node acts as a leader.

The cluster converges through shared observations and deterministic computation.

---

# Design Philosophy

The cluster operates by observing the current state rather than coordinating decisions.

Every node independently performs the same sequence of steps.

```

Observe

↓

Interpret

↓

Recover

↓

Continue

```

Because every node observes the same cluster state and uses the same algorithms, they naturally converge on identical decisions.

---

# Cluster Overview

The complete coordination pipeline is:

```

Heartbeat Publication

↓

Membership Observation

↓

Membership Snapshot

↓

Failure Detection

↓

Recovery Decision

↓

Hash Ring Rebuild

↓

Ownership Updated

↓

Normal Crawling Continues

```

Each stage owns one responsibility.

No stage performs work belonging to another stage.

---

# Stage 1 — Heartbeat Publication

Each crawler periodically publishes its current state.

A heartbeat communicates:

- node identity
- operational status
- timestamp
- implementation version

A heartbeat is an observation.

It is not proof that a node is healthy.

---

# Stage 2 — Membership Observation

Every crawler periodically reads the currently available heartbeats.

The Membership Monitor answers one question:

> "Which nodes are currently observable?"

It does not determine whether those nodes are healthy.

It only records observations.

---

# Stage 3 — Membership Snapshot

The observations are captured in an immutable Membership Snapshot.

The snapshot represents:

- visible nodes
- reported status
- observation time
- cluster size

The snapshot is a read model.

It is never modified after creation.

Future observations produce new snapshots.

---

# Stage 4 — Failure Detection

Failure Detection evaluates Membership Snapshots.

It determines whether observed behaviour suggests that a node has become unavailable.

This stage performs interpretation.

It does not perform recovery.

Typical state progression is:

```

Healthy

↓

Suspected

↓

Unavailable

↓

Recovered

```

These transitions are explicit and deterministic.

---

# Stage 5 — Recovery Decision

Once a node is considered unavailable, the cluster determines whether ownership must change.

Recovery never transfers ownership manually.

Instead, recovery determines whether the current cluster membership requires rebuilding the ownership model.

---

# Stage 6 — Consistent Hash Ring Rebuild

Recovery reconstructs the Consistent Hash Ring using the currently healthy membership.

Every healthy node performs this computation independently.

Because the algorithm is deterministic, every node reaches the same ownership assignments.

No synchronization is required.

---

# Stage 7 — Ownership Update

Once the rebuilt ring becomes active:

- ownership changes automatically
- routing immediately reflects the new ownership
- new crawl work follows the updated topology

No ownership tables are copied.

No queues are migrated.

Ownership is always derived from the current ring.

---

# Return to Normal Operation

Once ownership has been updated, the crawler continues processing URLs through the normal execution pipeline.

Cluster coordination remains independent of crawl execution.

The crawler therefore spends most of its lifetime executing crawl work rather than coordinating membership.

---

# Recovery Philosophy

Recovery is intentionally conservative.

The cluster should avoid unnecessary ownership changes caused by:

- temporary network delays
- short pauses
- brief infrastructure interruptions

Only sustained observations should result in ownership changes.

Stability is more valuable than reacting immediately.

---

# Independence of Components

Each component answers a different question.

| Component | Question |
|------------|----------|
| Heartbeat Publisher | "What is my current state?" |
| Membership Monitor | "Which nodes can I currently observe?" |
| Failure Detector | "Does the evidence indicate a failure?" |
| Recovery Coordinator | "Should the cluster rebuild ownership?" |
| Ownership Service | "Who owns this domain?" |

Keeping these responsibilities separate reduces coupling and simplifies reasoning.

---

# Cluster Invariants

The following must always remain true.

- Heartbeats are observations, not guarantees.
- Membership observations never imply failures.
- Failure Detection never rebuilds ownership directly.
- Recovery never transfers ownership manually.
- Ownership is always derived from the current hash ring.
- Every healthy node computes identical ownership independently.

Violating these rules weakens the distributed architecture.

---

# Failure Isolation

Failures should remain local whenever possible.

Examples:

- Missing heartbeat should not interrupt active crawling.
- Temporary transport failures should not immediately trigger recovery.
- Parser failures should never affect cluster membership.
- Fetch failures should never modify ownership.

Subsystems should fail independently.

This minimizes cascading failures.

---

# Observability

Cluster coordination should expose operational signals including:

- active nodes
- suspected nodes
- unavailable nodes
- recovery events
- ring generation
- heartbeat age
- recovery duration

These metrics improve operational visibility without affecting cluster behaviour.

---

# Future Contributor Notes

When modifying the cluster coordination pipeline:

- Preserve the separation between observation and interpretation.
- Keep recovery deterministic.
- Never introduce ownership synchronization.
- Never introduce a central coordinator unless the project's goals fundamentally change.
- Ensure that every healthy node can independently compute identical ownership.

The crawler's distributed design depends on deterministic convergence rather than centralized coordination.

Protect that property whenever extending the cluster.
# Chapter 11 — Resilience & Recovery Philosophy

---

# Purpose

A distributed crawler operates in an environment where failures are expected rather than exceptional.

Nodes may stop responding.

Network communication may be interrupted.

External websites may become unavailable.

Redis may temporarily fail.

HTTP requests may time out.

The crawler is designed to tolerate these situations without compromising the overall architecture.

This chapter describes the principles that make the system resilient.

---

# Design Philosophy

Failures are inevitable.

The architecture should assume they will occur.

Rather than attempting to prevent every failure, the crawler focuses on:

- isolating failures
- detecting failures
- recovering deterministically
- continuing useful work

A resilient system is one that continues operating correctly despite partial failures.

---

# Failure Scope

Failures should remain as local as possible.

Examples include:

- a failed HTTP request
- a parser exception
- a temporarily unavailable node
- a forwarding timeout

A local failure should not become a system-wide failure.

Subsystems should recover independently whenever possible.

---

# Recovery Strategy

The crawler follows four stages whenever a failure occurs.

```

Detect

↓

Contain

↓

Recover

↓

Resume

```

Each stage has a single purpose.

Skipping stages usually creates unnecessary complexity.

---

# Detect

The first responsibility is determining that something has gone wrong.

Detection should rely on observable evidence rather than assumptions.

Examples include:

- missing heartbeats
- repeated request failures
- connection timeouts
- unavailable infrastructure

Detection should avoid reacting to isolated events.

Temporary issues are common in distributed systems.

---

# Contain

Once detected, the failure should be prevented from spreading.

Examples:

- isolate failed HTTP requests
- prevent retry storms
- avoid ownership oscillation
- keep local queues operational

Containing failures protects healthy parts of the system.

---

# Recover

Recovery should restore normal operation using deterministic behaviour.

Examples include:

- rebuilding the hash ring
- resuming heartbeat publication
- restoring network connectivity
- continuing scheduled crawling

Recovery should avoid introducing additional coordination whenever possible.

---

# Resume

After recovery, normal execution should continue using the same pipeline.

The crawler should not require special execution paths after recovery.

Recovered work returns to the standard workflow.

---

# Recovery Principles

The crawler follows several recovery principles.

## Prefer Reconstruction

Whenever possible, reconstruct state rather than attempting to repair it.

Examples:

- rebuild ownership from membership
- recreate snapshots
- recompute routing

Deterministic reconstruction is simpler than synchronizing mutable state.

---

## Prefer Idempotency

Recovery actions should be safe to execute multiple times.

Repeated recovery should produce the same result.

Idempotent behaviour simplifies retry logic and operational tooling.

---

## Prefer Isolation

Recovery should affect only the components involved in the failure.

Avoid global pauses.

Avoid system-wide restarts.

Healthy components should continue operating.

---

## Prefer Explicit State

Recovery should move through clearly defined states.

Examples:

```

Healthy

↓

Suspected

↓

Unavailable

↓

Recovered

```

Explicit transitions improve observability and debugging.

---

# Failure Categories

The crawler recognizes several categories of failures.

## Infrastructure Failures

Examples:

- Redis unavailable
- network interruption
- DNS failure

These affect external dependencies.

---

## Execution Failures

Examples:

- HTTP timeout
- invalid response
- parser exception

These occur while processing crawl work.

---

## Cluster Failures

Examples:

- heartbeat timeout
- node unavailable
- membership change

These affect distributed coordination.

---

## Configuration Failures

Examples:

- invalid startup configuration
- missing required settings

These should prevent startup rather than allowing undefined behaviour.

---

# Cascading Failures

One of the primary goals of the architecture is preventing cascading failures.

Examples:

A parser failure should not:

- modify ownership
- stop heartbeat publication
- interrupt scheduling

A forwarding failure should not:

- rebuild the cluster
- invalidate deduplication
- pause local crawling

Subsystems fail independently.

Recovery remains local whenever possible.

---

# Observability During Recovery

Recovery should always be visible.

Operators should be able to answer:

- What failed?
- When did it fail?
- What recovered?
- How long did recovery take?
- Is the crawler healthy again?

Resilience without observability is difficult to operate.

---

# Design Trade-offs

The crawler intentionally prefers:

- deterministic recovery
- explicit state
- stable ownership
- predictable behaviour

over

- immediate reaction
- unnecessary coordination
- hidden automation

This may result in slightly slower recovery, but significantly reduces instability.

---

# Architectural Invariants

The following principles should always remain true.

- Recovery never transfers ownership manually.
- Recovery never bypasses the normal execution pipeline.
- Recovery never depends on hidden global state.
- Recovery should be repeatable.
- Recovery should be observable.
- Recovery should preserve deterministic ownership.

---

# Future Contributor Notes

When introducing new recovery behaviour, ask:

- Can the state be reconstructed instead?
- Is the action idempotent?
- Will this affect unrelated subsystems?
- Does this preserve deterministic behaviour?
- Can operators understand what happened?

If recovery requires increasing coordination between components, reconsider the design before implementation.

The crawler's resilience comes from simple, deterministic recovery rather than increasingly complex recovery logic.
# Chapter 12 — Crawl Resource Management

---

# Purpose

A crawler should maximize useful work without overwhelming either itself or the systems it interacts with.

Resource management exists to balance these competing goals.

The crawler continuously adjusts its behavior based on observed conditions while remaining polite to external servers and maintaining internal stability.

This chapter describes the principles governing crawl throughput rather than the implementation of any particular rate-control algorithm.

---

# Design Philosophy

The crawler does not attempt to crawl as fast as possible.

Instead, it attempts to crawl as fast as is **responsible**.

Throughput is important.

Stability is more important.

The objective is sustainable progress over long-running execution rather than short bursts of maximum performance.

---

# Two Independent Responsibilities

Resource management consists of two complementary concerns.

## Adaptive Throughput

Answers:

> "How fast can this domain currently be crawled?"

Adaptive throughput continuously adjusts crawl rate using observed behavior.

---

## Politeness

Answers:

> "Should another request be sent right now?"

Politeness enforces limits regardless of how much work is waiting.

Both responsibilities work together but remain independent.

---

# Independent Domain State

Every domain maintains its own execution state.

This prevents one poorly behaving website from slowing unrelated domains.

Examples of domain-specific state include:

- current crawl rate
- recent successes
- recent failures
- cooldown periods
- retry timing

Resource management decisions should always remain local to the affected domain.

---

# Feedback-Driven Adaptation

The crawler adjusts its behavior using observable signals.

Examples include:

- successful responses
- server errors
- request latency
- timeouts
- Retry-After directives

The crawler reacts to evidence rather than assumptions.

This allows behavior to adapt naturally as remote systems change.

---

# Stability Before Speed

Rapid oscillation is undesirable.

Small increases combined with larger decreases generally produce more stable long-term behavior.

The crawler intentionally prefers gradual improvement over aggressive expansion.

Predictable throughput is usually more valuable than temporary peaks.

---

# Fairness

No single domain should dominate crawler resources.

Resource management should ensure that work is distributed fairly across domains whenever possible.

Fairness improves:

- crawl diversity
- responsiveness
- overall system utilization

---

# Backpressure

The crawler should slow itself when evidence suggests that either the crawler or a remote system is under pressure.

Backpressure is a normal operating condition.

It is not considered a failure.

Responding gracefully to backpressure improves long-term throughput.

---

# Separation of Responsibilities

Resource management intentionally remains separate from scheduling.

Scheduling decides:

> "Which task should execute next?"

Resource management decides:

> "May this task execute now?"

Keeping these responsibilities separate allows each subsystem to evolve independently.

---

# Recovery

Resource management should naturally recover over time.

Temporary failures should not permanently reduce throughput.

Likewise, temporary success should not immediately produce aggressive behavior.

Recovery should be gradual and predictable.

---

# Observability

Resource management should expose operational information including:

- current crawl rates
- throttled requests
- cooldown periods
- domain activity
- adaptation events

These metrics help operators understand crawler behavior without affecting execution.

---

# Architectural Invariants

The following principles should always remain true.

- Resource management is domain-specific.
- Scheduling remains independent of rate control.
- Adaptation uses observed behavior.
- Politeness remains enforceable regardless of throughput.
- Temporary failures should not permanently affect crawl rate.
- Stable behavior is preferred over maximum speed.

---

# Common Architectural Smells

The following changes usually indicate that responsibilities are drifting.

### Scheduler computes crawl rates

Scheduling and adaptation have become coupled.

---

### Rate controller chooses crawl order

Resource management has taken ownership of scheduling.

---

### Domains share one global rate

Independent behavior has been lost.

---

### Throughput ignores server feedback

Adaptation is no longer evidence-based.

---

### Politeness bypassed during heavy load

Resource protection has been weakened.

---

# Future Contributor Notes

When modifying crawl resource management:

- Keep throughput adaptation independent from scheduling.
- Treat every domain independently.
- Prefer stable behavior over aggressive optimization.
- React only to observable evidence.
- Preserve politeness even under heavy load.

The crawler's objective is long-term sustainable throughput rather than short-term maximum request rate.
# Chapter 13 — Engineering Philosophy: Testing & Verification

---

# Purpose

Testing exists to verify correctness, protect architectural boundaries, and provide confidence when evolving the crawler.

The objective is not simply to increase test coverage.

The objective is to ensure that future changes preserve the behaviour and architectural principles established throughout this project.

A small collection of meaningful tests is more valuable than a large collection of shallow tests.

---

# Testing Philosophy

Testing should answer one question:

> "Can we safely change this component?"

A good test provides confidence.

It should not simply confirm that code executes.

Whenever practical, tests should verify observable behaviour rather than implementation details.

Refactoring should rarely require rewriting tests.

---

# Testing Pyramid

The crawler follows a balanced testing strategy.

```

Architecture Tests

↓

Integration Tests

↓

Unit Tests

```

Each layer verifies different properties of the system.

No single layer is sufficient on its own.

---

# Unit Tests

Unit tests verify the behaviour of a single component in isolation.

Examples include:

- value object validation
- hashing algorithms
- parser behaviour
- rate adaptation
- normalization

Unit tests should be:

- deterministic
- fast
- independent

---

# Integration Tests

Integration tests verify collaboration between multiple components.

Examples include:

- fetch → parser
- routing → forwarding
- heartbeat → membership
- failure detection → recovery

Integration tests provide confidence that independently correct components work correctly together.

---

# Architecture Tests

Architecture tests protect long-term maintainability.

Examples include verifying:

- dependency direction
- layer isolation
- composition root uniqueness
- forbidden imports

These tests help prevent architectural erosion.

---

# Determinism

Tests should produce the same result regardless of:

- machine
- operating system
- execution order
- wall-clock time

Deterministic tests are easier to trust and easier to debug.

---

# Time

Business logic should never depend directly on system time.

Injecting a Clock abstraction allows:

- deterministic testing
- repeatable simulations
- stable benchmarks

Avoid introducing hidden time dependencies.

---

# External Dependencies

Infrastructure should be tested against realistic behaviour whenever practical.

Business logic should remain testable without requiring external systems.

The level of isolation should match the purpose of the test.

---

# What We Prefer Not to Test

Avoid writing tests that verify:

- private methods
- implementation details
- internal helper functions

Instead, verify externally observable behaviour.

Tests should remain stable even if implementation changes.

---

# Regression Tests

Every defect that reaches the main branch should receive a regression test.

Regression tests protect future contributors from unintentionally reintroducing the same issue.

---

# Performance Tests

Performance is a feature.

Benchmark critical algorithms separately from functional tests.

Performance tests should:

- use representative workloads
- produce repeatable results
- document methodology
- compare relative behaviour over time

---

# Architectural Fitness Functions

Some architectural rules should be automatically verified.

Examples include:

- Business logic never imports infrastructure.
- Ownership remains derived.
- Parser remains policy-free.
- Scheduler remains execution-free.
- Infrastructure implements Ports.

Architecture should be continuously validated rather than periodically reviewed.

---

# Test Quality

A good test should be:

- easy to understand
- deterministic
- independent
- focused
- maintainable

Tests are production code.

They deserve the same level of engineering care.

---

# Future Contributor Notes

Before writing a new test, ask:

- What behaviour am I protecting?
- Will this test survive refactoring?
- Does it verify behaviour rather than implementation?
- Is there already another test verifying the same thing?

Prefer fewer, stronger tests over many overlapping ones.

The purpose of testing is confidence, not statistics.
# Chapter 14 — Performance Philosophy

---

# Purpose

Performance is an important quality attribute of the crawler, but it is never the primary objective.

The crawler is designed to be correct, deterministic, and maintainable before it is optimized.

This chapter describes the principles used when evaluating and improving performance throughout the project.

---

# Design Philosophy

Performance is not measured by how fast one component executes.

Performance is measured by how efficiently the entire system performs useful work over long-running execution.

Optimizing isolated components while reducing overall system stability is not considered an improvement.

---

# Optimization Order

Performance work should follow a consistent order.

```

Correctness

↓

Simplicity

↓

Measurement

↓

Optimization

↓

Verification

```

Optimizing before measuring usually increases complexity without improving real-world behaviour.

---

# Measure Before Optimizing

Performance improvements should always be driven by evidence.

Questions to ask before making changes include:

- Where is the bottleneck?
- Is this bottleneck significant?
- Is optimization justified?
- Can the improvement be measured?

Assumptions should never replace measurements.

---

# Architectural Performance

The architecture already provides many performance advantages.

Examples include:

- deterministic ownership
- isolated algorithms
- distributed workload
- independent domain state
- local scheduling

These architectural properties often provide greater long-term value than low-level code optimizations.

---

# Local Optimizations

Whenever possible, optimize individual subsystems independently.

Examples include:

- hashing
- scheduling
- parsing
- deduplication
- rate adaptation

Subsystem optimization should not require changes throughout the rest of the architecture.

---

# Avoid Premature Optimization

Not every piece of code requires optimization.

Simple, understandable code is preferred until measurements demonstrate that optimization is necessary.

Complexity should never be introduced without measurable benefit.

---

# Memory

Memory should be treated as a finite resource.

The crawler should avoid unnecessary allocation and duplication.

Where practical:

- reuse immutable data
- process incrementally
- avoid retaining unnecessary state

Memory efficiency should support long-running execution.

---

# Throughput

The objective is sustainable throughput.

Short-lived performance spikes are less valuable than predictable long-term behaviour.

The crawler should maintain steady progress rather than maximizing instantaneous request rates.

---

# Scalability

Performance improvements should continue to provide value as the crawler scales.

Examples include:

- additional domains
- additional nodes
- additional crawl depth

Optimizations that only improve trivial workloads should be carefully evaluated.

---

# Deterministic Algorithms

Whenever practical, deterministic algorithms are preferred.

Deterministic behaviour simplifies:

- debugging
- benchmarking
- operational analysis

Predictable systems are easier to optimize.

---

# Benchmarking

Benchmarks should represent realistic workloads.

Useful benchmarks measure:

- throughput
- latency
- scalability
- resource usage

Benchmark methodology should remain consistent over time so results can be compared meaningfully.

---

# Performance Trade-offs

Performance improvements should never compromise:

- correctness
- architectural boundaries
- determinism
- observability

If an optimization weakens these properties, it should be reconsidered.

---

# Architectural Invariants

The following principles should always remain true.

- Correctness is never sacrificed for speed.
- Measure before optimizing.
- Optimize subsystems independently whenever possible.
- Preserve deterministic behaviour.
- Benchmark using representative workloads.
- Keep performance improvements observable.

---

# Future Contributor Notes

Before implementing an optimization, ask:

- What problem am I solving?
- How will I measure success?
- Does this increase architectural complexity?
- Can this optimization remain isolated?
- Will another engineer understand why this change exists?

Performance improvements should make the crawler simpler to operate, not harder to understand.

---

# Engineering Takeaway

- Correctness before speed.
- Measure before optimizing.
- Optimize only where evidence exists.
- Preserve architectural simplicity.
- Sustainable throughput is more valuable than peak throughput.
# Chapter 15 — Operational Philosophy

---

# Purpose

Building a distributed system is only part of the engineering effort.

Operating it reliably over long periods is equally important.

This chapter describes the operational principles that guide how the crawler should be monitored, maintained, and observed throughout its lifetime.

The focus is not on specific operational tools, but on the engineering mindset required to run a distributed system successfully.

---

# Design Philosophy

Operations should answer one fundamental question:

> "Can we understand what the crawler is doing right now?"

If the answer is no, the system is difficult to operate regardless of how well it is implemented.

Operational visibility is considered a first-class engineering requirement rather than an optional enhancement.

---

# Simplicity First

Operational procedures should remain simple.

Engineers should be able to answer common questions without reading source code.

Examples include:

- Is the crawler healthy?
- Is work progressing?
- Are nodes communicating?
- Is throughput stable?
- Are failures increasing?

If answering these questions becomes difficult, operational complexity has become too high.

---

# Observability

The crawler should expose enough information to explain its own behaviour.

Useful observations include:

- crawl progress
- cluster membership
- ownership state
- queue depth
- request throughput
- recovery activity
- rate adaptation

Observability exists to explain behaviour, not merely to collect data.

---

# Health

Health represents the crawler's current ability to perform useful work.

Health is not simply:

- process running
- network reachable
- service started

A healthy crawler continues making meaningful progress through the crawl pipeline.

---

# Readiness

Readiness answers a different question.

> "Can this node safely participate in the cluster?"

A node may be healthy but not yet ready.

Examples include:

- initialization still running
- ownership not established
- coordination unavailable

Separating health from readiness improves deployment safety.

---

# Logging

Logs should describe significant events rather than every internal action.

Useful logs answer:

- What happened?
- When did it happen?
- Which subsystem was involved?
- What was the outcome?

Logs should support diagnosis without overwhelming operators.

---

# Metrics

Metrics should describe trends rather than individual events.

Examples include:

- throughput
- latency
- queue depth
- active nodes
- recovery frequency
- duplicate rate

Metrics help identify gradual changes that individual log messages cannot reveal.

---

# Failure Visibility

Failures should never remain hidden.

When a subsystem encounters a significant problem, operators should be able to determine:

- what failed,
- when it failed,
- what recovered,
- whether action is required.

Silent failures are usually more harmful than visible failures.

---

# Operational Stability

The crawler should behave predictably during long-running execution.

Avoid unnecessary operational surprises such as:

- sudden throughput oscillation
- repeated ownership changes
- uncontrolled retry behaviour
- excessive log volume

Stable systems are easier to operate than highly reactive ones.

---

# Incremental Change

Operational changes should be introduced gradually.

Examples include:

- configuration updates
- performance tuning
- deployment changes

Small, observable changes reduce operational risk and simplify troubleshooting.

---

# Recovery Visibility

Recovery should be observable.

Operators should understand:

- why recovery began,
- what changed,
- how long it took,
- whether it completed successfully.

Recovery should never appear as unexplained behaviour.

---

# Documentation

Operational knowledge should remain close to the project.

Useful documentation includes:

- deployment guidance
- recovery procedures
- benchmark methodology
- configuration reference
- common troubleshooting steps

Documentation is part of the operational system.

---

# Operational Invariants

The following principles should always remain true.

- Health and readiness represent different concepts.
- Significant failures are observable.
- Recovery is visible.
- Metrics explain trends.
- Logs explain events.
- Operational procedures remain simple.
- The system should explain its own behaviour whenever possible.

---

# Future Contributor Notes

Before introducing new operational behaviour, ask:

- Does this improve understanding of the system?
- Will operators know when something goes wrong?
- Can this behaviour be observed?
- Does it increase unnecessary operational complexity?

Operational improvements should make the crawler easier to understand rather than simply generating more information.

---

# Engineering Takeaway

- A distributed system that cannot explain itself is difficult to operate.
- Health and readiness solve different problems.
- Logs explain events.
- Metrics explain trends.
- Recovery should always be visible.
- Simplicity is an operational feature.
# Chapter 16 — Development Standards

---

# Purpose

The long-term quality of the crawler depends not only on its architecture, but also on the engineering practices used to evolve it.

This chapter defines the development principles that help preserve architectural consistency as the project grows.

These standards are intentionally high-level.

Repository-specific tooling, formatting rules, and contribution workflows should be documented separately.

---

# Design Philosophy

Every change should leave the project in a better state than it was before.

Improvements do not always mean adding features.

Examples of valuable improvements include:

- simplifying existing code
- improving readability
- strengthening tests
- clarifying documentation
- reducing coupling

Long-term maintainability is more valuable than short-term feature velocity.

---

# Preserve the Architecture

The architecture is considered a long-term asset.

New code should fit naturally into the existing design.

Avoid introducing shortcuts that bypass established boundaries.

If a feature appears difficult to integrate, reconsider the design before modifying the architecture.

---

# Keep Responsibilities Focused

Every component should continue owning one primary responsibility.

Avoid allowing classes, services, or packages to accumulate unrelated behaviour.

Small, focused components are easier to:

- understand
- test
- replace
- review

---

# Prefer Extension Over Modification

Whenever practical, extend existing abstractions rather than rewriting them.

Examples include:

- implementing an existing Port
- introducing a new strategy
- adding a new adapter

Stable interfaces should evolve more slowly than implementations.

---

# Refactor Continuously

Refactoring is a normal part of development.

Do not postpone obvious improvements simply because the current implementation works.

Small, continuous refactoring is usually safer than large architectural rewrites.

Refactoring should preserve observable behaviour.

---

# Documentation

Code explains implementation.

Documentation explains intent.

When architectural decisions change, update the relevant documentation in the same change.

Documentation should evolve alongside the codebase rather than becoming an afterthought.

---

# Reviews

Code reviews should focus primarily on:

- correctness
- architectural consistency
- maintainability
- clarity

Style issues should be handled automatically by tooling whenever possible.

Human review time should be spent on engineering decisions rather than formatting.

---

# Backward Compatibility

Changes should avoid breaking established architectural contracts without strong justification.

If an interface must change:

- document the reason,
- evaluate the impact,
- update affected documentation.

Stable abstractions reduce long-term maintenance cost.

---

# Simplicity

Prefer the simplest design that satisfies the requirements.

Avoid introducing:

- unnecessary abstraction
- speculative generalization
- premature extensibility

Future flexibility should come from good architecture rather than excessive indirection.

---

# Technical Debt

Technical debt should be acknowledged and managed deliberately.

Avoid accumulating hidden complexity.

When introducing temporary compromises, clearly identify them and establish a plan for resolving them.

Short-term convenience should not become permanent architecture.

---

# Continuous Improvement

Every contribution should aim to improve at least one aspect of the project.

Examples include:

- clearer naming
- stronger tests
- better documentation
- reduced complexity
- improved observability

The codebase should gradually become easier to maintain over time.

---

# Definition of Done

A change should be considered complete only when:

- behaviour is correct,
- architectural boundaries remain intact,
- tests pass,
- documentation is updated if needed,
- the implementation is understandable to another engineer.

Completeness includes maintainability, not only functionality.

---

# Architectural Invariants

The following principles should remain true throughout the lifetime of the project.

- Preserve subsystem boundaries.
- Keep responsibilities focused.
- Extend before replacing.
- Refactor continuously.
- Documentation evolves with implementation.
- Simplicity is preferred over cleverness.

---

# Future Contributor Notes

Before opening a pull request, ask:

- Does this change strengthen or weaken the architecture?
- Would another engineer understand this implementation without explanation?
- Is there a simpler solution?
- Have I updated documentation where necessary?
- Does this change make future development easier?

The goal is not simply to write working code.

The goal is to leave the project healthier than it was before.

---

# Engineering Takeaway

- Architecture is a long-term investment.
- Simplicity scales better than cleverness.
- Documentation and code evolve together.
- Refactoring is part of development.
- Every contribution should improve the project, not merely change it.
# Chapter 17 — Project Evolution

---

# Purpose

Every software project evolves through a series of architectural decisions.

Understanding *why* those decisions were made is often more valuable than understanding the implementation itself.

This chapter summarizes the major stages in the evolution of the Distributed Web Crawler and explains how each stage contributed to the current architecture.

Rather than documenting individual commits or implementation details, this chapter captures the architectural progression of the project.

---

# Evolution Philosophy

The project was developed incrementally.

Each milestone introduced one major capability while preserving the architectural principles established by previous milestones.

This approach provided three benefits:

- every milestone produced a working system,
- architectural decisions could be validated before additional complexity was introduced,
- new functionality was added without requiring large-scale redesign.

The architecture was allowed to evolve, but never to drift.

---

# Phase 1 — Architectural Foundation

The first phase established the structure of the project.

This included:

- repository organization,
- layered architecture,
- Hexagonal Architecture,
- Ports and Adapters,
- dependency direction,
- immutable domain models,
- configuration system,
- composition root.

The objective of this phase was to create stable foundations before implementing crawler behaviour.

---

# Phase 2 — Distributed Ownership

The second phase introduced distributed coordination.

Major capabilities included:

- Consistent Hash Ring,
- deterministic ownership,
- ownership resolution,
- cluster-aware routing.

Ownership was intentionally designed as a derived property rather than persistent state.

This decision simplified future recovery and reduced coordination requirements.

---

# Phase 3 — Distributed Coordination

The crawler evolved from a standalone process into a distributed system.

Major capabilities included:

- forwarding,
- membership observation,
- heartbeat publication,
- failure detection,
- recovery coordination.

Each capability was introduced independently while preserving subsystem boundaries.

---

# Phase 4 — Crawl Execution

Once distributed coordination was established, the crawler gained its execution pipeline.

Major capabilities included:

- frontier management,
- scheduling,
- fetching,
- parsing,
- deduplication.

The execution pipeline intentionally followed a linear processing model where each stage owned one responsibility.

---

# Phase 5 — Adaptive Behaviour

The final architectural phase focused on long-running operation.

Major capabilities included:

- adaptive throughput,
- crawl politeness,
- resource management,
- operational visibility,
- resilience.

Rather than maximizing request rate, the crawler learned to balance throughput with stability.

---

# Architectural Themes

Several ideas remained consistent throughout every phase.

These include:

- deterministic behaviour,
- explicit ownership,
- clear subsystem boundaries,
- infrastructure independence,
- observable runtime behaviour,
- replaceable implementations.

New functionality was expected to strengthen these principles rather than replace them.

---

# Lessons Learned

Several architectural lessons became clear during development.

- Strong foundations reduce future complexity.
- Clear ownership simplifies distributed systems.
- Small, focused subsystems are easier to evolve.
- Deterministic behaviour simplifies debugging and recovery.
- Simplicity usually outperforms unnecessary abstraction.

These lessons influenced every subsequent milestone.

---

# Looking Forward

Although implementation milestones are complete, the architecture is intentionally designed to continue evolving.

Future work should build upon these foundations rather than redesign them.

The remaining roadmap focuses on strengthening the existing architecture instead of expanding it unnecessarily.

---

# Engineering Takeaway

- Build foundations before features.
- Introduce complexity gradually.
- Preserve architectural principles throughout development.
- Let the architecture evolve, but never drift.
- Every milestone should strengthen the system as a whole.
# Chapter 18 — Future Roadmap

---

# Purpose

The architecture described throughout this handbook provides a stable foundation for future development.

The purpose of this roadmap is not to predict every future feature.

Instead, it defines the direction in which the project should evolve while preserving its architectural principles.

Future development should strengthen the existing design rather than expanding its scope unnecessarily.

---

# Roadmap Philosophy

The crawler is intentionally designed to evolve incrementally.

New capabilities should build upon existing architectural foundations.

Large-scale redesign should remain the exception rather than the default approach.

Before introducing a new feature, ask:

> "Does this strengthen the architecture or merely increase functionality?"

Features that improve the architecture are generally preferred.

---

# Areas for Future Development

The following areas represent natural extensions of the current design.

## Scalability

Continue improving the crawler's ability to handle:

- larger crawl frontiers,
- additional cluster nodes,
- higher throughput,
- longer-running crawl sessions.

Scalability improvements should preserve deterministic behaviour and subsystem independence.

---

## Reliability

Future work may improve:

- fault tolerance,
- recovery efficiency,
- operational resilience,
- configuration validation.

Reliability improvements should avoid introducing unnecessary coordination or hidden state.

---

## Observability

Future enhancements may provide better visibility into crawler behaviour.

Examples include:

- richer metrics,
- improved diagnostics,
- enhanced operational dashboards,
- additional benchmarking.

Observability should improve understanding rather than increase operational complexity.

---

## Performance

Performance work should remain evidence-driven.

Potential areas include:

- algorithm refinement,
- memory efficiency,
- scheduling efficiency,
- routing performance.

Optimizations should preserve architectural clarity.

---

## Developer Experience

Improving the development experience is a worthwhile investment.

Examples include:

- improved documentation,
- additional examples,
- better local tooling,
- clearer diagnostics.

Making the project easier to understand benefits every future contributor.

---

# What Is Intentionally Out of Scope

The crawler has a clearly defined purpose.

Features that significantly expand that purpose should be evaluated carefully.

Examples include:

- unrelated application domains,
- features that bypass architectural boundaries,
- implementation shortcuts that weaken subsystem ownership,
- technology changes that provide little architectural value.

Not every possible feature improves the project.

A focused system is usually more valuable than a feature-rich one.

---

# Evaluating Future Features

Before implementing a new capability, consider the following questions.

- Does it solve a real engineering problem?
- Does it fit naturally into the existing architecture?
- Can it be implemented without violating subsystem boundaries?
- Will another engineer expect to find this feature in this project?
- Does it improve the crawler as a crawler?

A feature should satisfy most of these questions before being added.

---

# Architectural Growth

Future development should favour:

- stronger abstractions,
- simpler implementations,
- clearer subsystem responsibilities,
- improved observability,
- better operational reliability.

Growth should increase the quality of the architecture rather than simply increasing the amount of code.

---

# What Should Remain Stable

The following architectural principles are expected to remain stable over the lifetime of the project.

- deterministic ownership,
- derived cluster state,
- infrastructure independence,
- Ports and Adapters,
- single-responsibility subsystems,
- explicit runtime pipelines,
- observable system behaviour.

Future evolution should build upon these principles rather than replacing them.

---

# Signs the Project Is Drifting

Future contributors should pause and reconsider if proposed work requires:

- introducing a central coordinator,
- storing derived ownership,
- bypassing existing Ports,
- merging unrelated subsystems,
- embedding business logic into infrastructure,
- sacrificing simplicity for speculative flexibility.

These are usually indicators that the architecture is moving away from its original design goals.

---

# Long-Term Vision

The long-term objective is not to become the largest crawler.

The objective is to become a well-engineered distributed crawler that demonstrates:

- clear architecture,
- maintainable design,
- deterministic distributed behaviour,
- strong engineering discipline.

The project's success should be measured by the quality of its engineering rather than the number of implemented features.

---

# Engineering Takeaway

- Let the architecture evolve without changing its identity.
- Prefer focused improvements over feature expansion.
- Preserve the principles established throughout the project.
- Evaluate every feature against the architecture, not just the requirements.
- A well-engineered system ages better than a feature-rich one.
# Chapter 19 — Continuation Guide for Future Contributors

---

# Purpose

This handbook documents the architecture of the Distributed Web Crawler.

This chapter explains how future contributors should approach the project.

Its goal is to reduce onboarding time, preserve architectural consistency, and provide a safe path for extending the system.

The guidance applies equally to human contributors and AI-assisted development.

---

# Before Writing Code

Do not begin by reading implementation details.

Instead, understand the architecture first.

Recommended reading order:

1. Executive Summary
2. Design Philosophy
3. Architecture Blueprint
4. Repository Organization
5. Runtime Behaviour
6. Engineering Practices

Only after understanding these chapters should implementation details be explored.

Understanding the architecture first reduces the likelihood of introducing changes that conflict with the overall design.

---

# Build the Correct Mental Model

The crawler should be viewed as a collection of cooperating subsystems.

Each subsystem owns one responsibility.

Examples include:

- ownership
- routing
- scheduling
- fetching
- parsing
- recovery
- resource management

Subsystems cooperate through clearly defined interfaces.

Avoid thinking of the crawler as one large application.

Think of it as a pipeline of independent components.

---

# Preserve the Core Principles

The following principles should guide every architectural decision.

- deterministic behaviour
- explicit ownership
- single-responsibility subsystems
- infrastructure independence
- observable runtime behaviour
- simple, understandable workflows

These principles are more important than any individual implementation.

---

# Safe Ways to Extend the Project

When adding new functionality:

1. Identify the subsystem that owns the responsibility.
2. Extend existing abstractions before introducing new ones.
3. Keep business rules inside the Core Domain.
4. Access infrastructure through existing Ports.
5. Preserve dependency direction.
6. Add or update tests that verify the new behaviour.
7. Update documentation if the architectural intent changes.

Small, incremental improvements are preferred over large redesigns.

---

# Common Mistakes to Avoid

The following changes usually indicate architectural drift.

- storing derived ownership,
- bypassing Ports,
- introducing business rules into Infrastructure,
- combining unrelated responsibilities,
- creating shortcuts around existing workflows,
- coupling independent subsystems.

If a proposed solution requires one of these changes, reconsider the design before implementation.

---

# When Architectural Changes Are Appropriate

Not every change should preserve the current design unchanged.

Architectural evolution is appropriate when:

- a fundamental limitation has been identified,
- multiple workarounds indicate a missing abstraction,
- measurable evidence demonstrates that the current design no longer satisfies project goals.

Architectural changes should be deliberate rather than opportunistic.

---

# Repository Navigation

When investigating a feature:

- start with the relevant handbook chapter,
- identify the owning subsystem,
- locate the corresponding package,
- understand the existing tests,
- then review the implementation.

Following this sequence makes it easier to understand why the code exists before examining how it is written.

---

# Working with AI Coding Assistants

AI coding assistants are most effective when they understand the architecture before generating code.

Provide:

- the relevant handbook chapters,
- the affected subsystem,
- the desired behaviour,
- architectural constraints.

Avoid requesting isolated code changes without sufficient architectural context.

Review AI-generated code using the same engineering standards applied to human contributions.

---

# Before Merging a Change

Review the following questions.

- Does this preserve subsystem boundaries?
- Does it keep responsibilities focused?
- Does it maintain deterministic behaviour?
- Are tests sufficient?
- Is the implementation understandable?
- Does the documentation still reflect the architecture?

If any answer is uncertain, revisit the design before merging.

---

# Long-Term Stewardship

The goal of future contributors is not simply to add features.

The goal is to preserve and strengthen the architecture while allowing the implementation to evolve.

A successful contribution should leave the project:

- easier to understand,
- easier to test,
- easier to operate,
- easier to extend.

Every contribution should improve the project for the next contributor.

---

# Onboarding Checklist

A new contributor should be able to answer the following questions before making architectural changes.

- What problem does the crawler solve?
- How is work processed through the runtime pipeline?
- Which subsystem owns the proposed change?
- Which architectural boundaries must remain intact?
- How will correctness be verified?
- Does the change align with the long-term vision?

If these questions can be answered confidently, implementation can begin with a shared understanding of the architecture.

---

# Engineering Takeaway

- Learn the architecture before changing the implementation.
- Extend existing subsystems whenever possible.
- Preserve the project's guiding principles.
- Keep changes incremental and understandable.
- Leave the project in a better state than you found it.
## How to Use This Handbook

This document is not intended to be read sequentially every time.

Recommended usage:

• New contributors
    Read Parts I–III.

• Engineers implementing new features
    Read Parts II–V.

• Engineers debugging production issues
    Read Part III and Part IV.

• AI coding assistants
    Use the relevant chapter together with the corresponding implementation.

The handbook complements the source code.
It does not replace it.
# Appendix A — Engineering Glossary

| Term | Definition |
|------|------------|
| Adapter | Concrete implementation of a Port. Usually interacts with external systems. |
| Application Service | Coordinates a workflow without implementing the underlying algorithms. |
| Architecture | The long-term organization of the system and the relationships between its components. |
| Bloom Filter | Probabilistic structure used to efficiently identify previously seen URLs. |
| Cluster | Collection of crawler nodes working together. |
| Composition Root | The single location responsible for constructing and wiring application dependencies. |
| Consistent Hash Ring | Deterministic algorithm used to assign domain ownership across crawler nodes. |
| Core Domain | Technology-independent business model of the crawler. |
| Crawl Frontier | Collection of URLs waiting to be scheduled for crawling. |
| Crawl Pipeline | Ordered sequence of processing stages through which every URL passes. |
| Deduplication | Process of preventing previously discovered URLs from being processed again. |
| Derived Ownership | Ownership computed from the current hash ring rather than stored persistently. |
| Domain Event | Immutable record describing something that has already happened. |
| Domain Name | Canonical representation of a website domain used for ownership and politeness decisions. |
| Failure Detection | Process of interpreting cluster observations to determine whether a node has become unavailable. |
| Fetch Result | Output produced by the Fetcher after retrieving a remote resource. |
| Fetcher | Component responsible for retrieving remote resources. |
| Frontier | Local queue of pending crawl work owned by a crawler node. |
| Heartbeat | Periodic status update published by a crawler node. |
| Infrastructure | Layer responsible for interacting with external systems such as networking and persistence. |
| Membership Snapshot | Immutable representation of currently observed crawler nodes. |
| Node | Independent crawler instance participating in the distributed cluster. |
| Ownership | Deterministic assignment of a domain to a crawler node. |
| Parser | Component responsible for extracting structured information and discovered URLs from fetched content. |
| Pipeline | Ordered sequence of independent processing stages. |
| Politeness | Mechanism ensuring remote servers are crawled responsibly. |
| Port | Interface describing a capability required by the application. |
| Rate Policy | Component responsible for determining crawl rate based on observed behaviour. |
| Recovery | Process of restoring normal cluster operation after failures. |
| Repository | Abstraction responsible for storing or retrieving persistent data. |
| Routing | Process of determining whether work should remain local or be forwarded to another node. |
| Scheduler | Component responsible for selecting the next crawl task for execution. |
| Snapshot | Immutable view of subsystem state at a specific point in time. |
| Subsystem | Independent architectural component owning one primary responsibility. |
| Token Bucket | Rate-limiting mechanism enforcing crawl politeness. |
| URL Fingerprint | Stable identifier used during deduplication. |
| Value Object | Immutable object defined entirely by its value rather than identity. |
# Appendix B — Architecture Diagrams

---

# 1. High-Level Architecture

```text
                Presentation
                      │
                      ▼
               Application Layer
                      │
                      ▼
                 Core Domain
                      ▲
                      │
              Ports (Interfaces)
                      ▲
                      │
              Infrastructure
```

---

# 2. Repository Organization

```text
distributed-web-crawler/

├── docs/
├── src/
│   ├── presentation/
│   ├── application/
│   ├── core/
│   ├── infrastructure/
│   └── bootstrap/
├── tests/
├── scripts/          quality gates, doc checker, benchmarks
└── deploy/
```

---

# 3. Dependency Direction

```text
Presentation
      │
      ▼
Application
      │
      ▼
Core Domain
      ▲
      │
Ports
      ▲
      │
Infrastructure
```

Dependencies always point toward abstractions.

---

# 4. Crawl Execution Pipeline

```text
Discovered URL
      │
      ▼
Normalization
      │
      ▼
Deduplication
      │
      ▼
Ownership Resolution
      │
      ▼
Routing
      │
      ▼
Forwarding (if remote)
      │
      ▼
Frontier
      │
      ▼
Scheduler
      │
      ▼
Rate Control
      │
      ▼
HTTP Fetch
      │
      ▼
Parser
      │
      ▼
Discovered URLs
      │
      └───────────────► Repeat
```

---

# 5. Cluster Coordination Pipeline

```text
Heartbeat Publication
          │
          ▼
Membership Observation
          │
          ▼
Membership Snapshot
          │
          ▼
Failure Detection
          │
          ▼
Recovery Decision
          │
          ▼
Hash Ring Rebuild
          │
          ▼
Ownership Updated
          │
          ▼
Normal Crawling
```

---

# 6. Runtime Layer Responsibilities

```text
Parser
   │
   ▼
Discovered URLs

↓

Deduplication

↓

Ownership

↓

Routing

↓

Scheduler

↓

Rate Control

↓

Fetcher
```

Each stage owns one responsibility.

---

# 7. Cluster State Evolution

```text
Healthy
   │
   ▼
Suspected
   │
   ▼
Unavailable
   │
   ▼
Recovered
```

State transitions should remain explicit and observable.

---

# 8. System Evolution

```text
Architecture

↓

Distributed Ownership

↓

Cluster Coordination

↓

Crawler Execution

↓

Adaptive Resource Management
```

Each phase builds upon the previous one without redesigning the architecture.