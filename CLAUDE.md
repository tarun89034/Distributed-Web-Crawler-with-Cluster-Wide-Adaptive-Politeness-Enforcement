# Distributed Web Crawler

Welcome.

This repository contains a production-style Distributed Web Crawler built as a systems engineering project.

The project emphasizes:

- Distributed Systems
- Software Architecture
- Maintainability
- Deterministic Behaviour
- Engineering Discipline

This repository is **not** an experimental playground.

Preserve the architecture before adding functionality.

---

# Read These First

Before making any code changes, read the following documents in order:

1. `docs/PRD.md` — the product requirements
2. `docs/ENGINEERING_HANDBOOK.md` — the architecture and its rationale
3. `docs/CURRENT_PROJECT_STATE.md` — the authoritative implementation status
4. `docs/SESSION_HANDOFF_M<n>.md` — the most recent one, for what the last
   milestone did and what the next must not break

Exactly one session handoff exists at a time; each milestone replaces its
predecessor's.

Do **not** begin implementation until you understand:

- the product goals,
- the architecture,
- the current implementation state.

---

# Project Philosophy

This project exists to demonstrate excellent backend systems engineering.

Prioritize:

- correctness over raw performance,
- determinism over implicit behaviour,
- maintainability over cleverness,
- simplicity over unnecessary abstraction,
- observability over hidden state.

The goal is not to build the largest crawler.

The goal is to build one of the cleanest.

---

# Non-Negotiable Rules

## Product

- Follow the Product Requirements.
- Stay within the documented scope.
- Do not introduce unrelated features.

Examples of out-of-scope work include:

- Machine Learning
- LLMs
- Recommendation Systems
- Browser Automation
- Analytics Platforms
- Search Engine Features

---

## Architecture

Preserve the documented architecture.

Never violate dependency direction.

```
Presentation
      ↓
Application
      ↓
Core
      ↑
Ports
      ↑
Infrastructure
```

Infrastructure implements Ports.

Business logic belongs in Core and Application.

---

## Ownership

Ownership is always derived.

Never:

- persist ownership,
- synchronize ownership,
- manually rebalance ownership.

---

## Load-Bearing Invariants

These are properties the implementation currently depends on, each guarded by
a test that fails the build. Breaking one is not a style question.

- **The inspect-to-consume window has no suspension point.** Nothing between
  `Frontier.peek_candidates` and `Frontier.take` may await I/O, or a
  concurrent dispatcher could consume an entry other than the one it
  inspected. This is why the `DispatchGate` and `EventPublisher` ports are
  synchronous.
- **Application services never sleep, loop, or hold a timer.** Waiting belongs
  to `CrawlLoop` and `HeartbeatScheduler`, both in infrastructure.
- **Core imports no infrastructure**, and `core`/`application` import no
  storage library.
- **A subscriber cannot affect the crawl.** Its exceptions are contained; it is
  never awaited; nothing downstream reads what it did.
- **The frontier journal is per node.** Two nodes on one file would each
  recover the other's URLs and crawl domains they do not own.
- **A canonical claim may only affect URLs on the host that made it.** The
  seen-URL filter is shared and cannot delete, so a cross-host claim taken at
  face value would let one page bar arbitrary URLs from the crawl permanently.
  An honoured claim goes through deduplication and routing like any other
  discovery — never straight into a frontier — which is also why canonical
  cycles terminate.

---

## Subsystem Responsibilities

Parser

- extracts information
- never applies crawl policy
- records `noindex`, `nofollow`, and canonical links; obeys none of them

Scheduler

- selects work
- never executes work
- publishes nothing between `peek_candidates` and `take`

Networking

- transports messages
- never computes ownership

Robots Policy

- decides *whether* a URL may be fetched
- never decides *when* — that is the Politeness Controller's

Canonical Policy

- decides whether a page's `<link rel="canonical">` claim may be believed
- honours a claim only when it names the host that made it
- that rule is a **security boundary**, not a preference, and is not
  configurable
- never places anything itself — an honoured claim is handed back and enters
  the crawl as an ordinary discovery

Politeness Controller

- decides *when* a domain may be contacted
- holds every reason a domain waits, and applies the longest of them

Event Dispatcher

- carries published facts to subscribers
- never lets a subscriber affect the crawl

Infrastructure

- implements Ports
- contains no business logic

Application Services

- orchestrate workflows
- do not implement domain algorithms
- publish events through `EventPublisher`; never subscribe

Subscribers

- observe
- never act

---

# Engineering Principles

Every change should improve one or more of:

- maintainability,
- correctness,
- observability,
- reliability,
- scalability.

Avoid:

- speculative abstractions,
- premature optimization,
- hidden coupling,
- duplicated business logic.

---

# Working Style

For every implementation request:

1. Read the relevant documentation.
2. Explain your understanding.
3. Produce an implementation plan.
4. Identify architectural impact.
5. Implement incrementally.
6. Run quality gates.
7. Wait for verification before moving to the next milestone.

Do **not** implement multiple milestones unless explicitly requested.

---

# Quality Gates

Every completed milestone must pass:

- Ruff Format
- Ruff Lint
- MyPy (Strict)
- Pytest
- Benchmarks (when applicable)

A milestone is **not complete** until all quality gates pass.

---

# Documentation

If architectural intent changes, update:

- `docs/PRD.md` (only if product requirements change)
- `docs/ENGINEERING_HANDBOOK.md` (if architecture or engineering philosophy changes)
- `docs/CURRENT_PROJECT_STATE.md` (if project progress changes)

Every milestone also writes `docs/SESSION_HANDOFF_M<n>.md` and deletes its
predecessor.

Do not allow documentation to diverge from implementation. **Check counts and
claims against the repository rather than against the previous document** —
copying a figure forward is how a document becomes confidently wrong, and it
has happened here.

---

# Current Project State

Current implementation status is maintained in:

docs/CURRENT_PROJECT_STATE.md

Do not infer project progress from commit history.

---

# When Unsure

If a design decision is unclear:

1. Preserve architectural consistency.
2. Prefer the simpler solution.
3. Extend existing abstractions.
4. Avoid introducing new top-level concepts.
5. Ask for clarification before making architectural changes.

Consistency is preferred over novelty.

---

# Definition of Success

Every contribution should strengthen one or more of the following:

- Clean Architecture
- Distributed Systems Design
- Deterministic Behaviour
- Maintainability
- Operational Clarity
- Long-Term Evolvability

The quality of the engineering is the primary deliverable of this repository.