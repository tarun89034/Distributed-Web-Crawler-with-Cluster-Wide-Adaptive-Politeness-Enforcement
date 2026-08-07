# Final Project Summary

**Distributed Web Crawler — v1.1.0, feature complete.**

Twenty milestones. This document is the one to read if you have five minutes
and want to know what was built, how it is put together, and what was learned
building it.

---

## What this is

A horizontally scalable web crawler in which several independent nodes operate
as one logical crawler, coordinating through Redis and a consistent hash ring,
with no coordinator, no leader, and no consensus protocol.

It is a **distributed systems engineering project first and a crawler
second**. That ordering is not modesty — it decided the scope. Every feature
here exists because it demonstrates something about building distributed
backend systems; every feature that would have made it a *better crawler*
without demonstrating anything new was refused. There is no JavaScript
rendering, no index, no ranking, and no machine learning, and each of those
absences was a decision rather than an omission.

The primary deliverable is the engineering.

---

## Architecture, briefly

Five layers with dependencies pointing inward, hexagonal inside:

```
bootstrap/          composition root — the only place objects are wired
  presentation/     CLI, ring visualizer
    infrastructure/ adapters: hashing, persistence, scheduling, http,
                    network, messaging, observability
      application/  services orchestrating the domain through ports
        core/       models, value objects, events, exceptions, ports
```

`core` has zero third-party imports. Every boundary the crawler crosses is a
`typing.Protocol` in `core.interfaces`. Delete the entire infrastructure layer
and the domain still compiles — which is not a rhetorical claim, it is a test.

The diagrams are in [ARCHITECTURE_OVERVIEW.md](ARCHITECTURE_OVERVIEW.md); the
arguments are in [Architecture.md](Architecture.md).

### The three ideas everything else follows from

**1. Ownership is derived, never stored.** Each node builds a consistent hash
ring from observed membership and computes `owner_for(domain)` locally. Every
healthy node reaches the same answer without exchanging a message about it.
There is no coordinator to elect, no ownership table to synchronise, and no
migration protocol to get wrong. A node failing means the ring is rebuilt
without it and its domains move *because the arithmetic moved them*.

**2. Redis stores observations, never conclusions.** Heartbeats, membership,
rate state, and the seen-URL filter — facts that must be shared. It never
holds ownership, scheduling, routing, or recovery decisions, all of which are
derivable. This is why a node with an unreachable Redis is *degraded* rather
than broken: it keeps crawling what it owns, because what it owns was never
something it looked up.

**3. Each subsystem owns exactly one responsibility, and the boundaries are
tested.** The parser extracts and obeys nothing it records. The scheduler
selects and never executes. Robots decides *whether*; politeness decides
*when*. Events describe, and nothing about the crawl depends on who heard.
These are not aspirations in a document — a couple of dozen tests fail the
build when one is crossed, including AST guards over specific source files.

---

## Implemented capabilities

| | |
|---|---|
| Distributed crawl execution | Several nodes as one logical crawler |
| Deterministic derived ownership | Consistent hashing, 128 virtual nodes per node |
| Cross-node forwarding | `POST /enqueue`, transport-idempotent |
| Cluster-wide deduplication | Redis Bloom filter, atomic check-and-add |
| URL normalisation | Conservative and idempotent |
| Bounded priority frontier | Deterministic ageing, FIFO within a class |
| Durable frontier | SQLite journal, replayed at startup (opt-in) |
| Per-domain politeness | Token bucket |
| Adaptive rate control | AIMD per domain |
| HTTP fetching and HTML parsing | aiohttp, BeautifulSoup, encoding detection |
| `robots.txt` | Retrieved, parsed, cached, obeyed |
| SSRF protection | Non-public addresses refused on the resolved address |
| Canonical URL handling | Same-host only, as a security boundary |
| Retry of failed fetches | Capped exponential backoff with jitter |
| Cluster coordination | Heartbeats, membership, failure detection, recovery |
| Domain events | Inline or queued dispatch, three subscribers |
| Operational surface | `/health`, `/ready`, `/metrics`, validation, shutdown |
| Release engineering | Container, compose cluster, CI, changelog, MIT |

A **domain waits for the longest of its four constraints** — token bucket,
`Retry-After`, `Crawl-delay`, retry backoff — never the shortest. Each is a
separate promise, and satisfying one says nothing about the others. That one
sentence is a fair sample of how the whole system is reasoned about.

Current counts are generated from the source in
[REPOSITORY_STATISTICS.md](REPOSITORY_STATISTICS.md), and CI fails if that
document and the repository disagree.

---

## Technology stack

Deliberately small. Every dependency had to earn its place, and there are
three.

| | | Why |
|---|---|---|
| Python 3.13 | | `StrEnum`, PEP 695 generics, mature asyncio |
| `aiohttp` | Apache-2.0 | Async HTTP client, and the forwarding server |
| `beautifulsoup4` | MIT | HTML parsing that survives real-world markup |
| `redis` | MIT | Coordination store; asyncio interface only |

Nothing copyleft is distributed. Tooling is `uv`, `ruff`, `mypy --strict`, and
`pytest`; the container is a two-stage build producing a 211 MB non-root
image; CI is GitHub Actions.

**What is deliberately absent** is more informative than what is present: no
web framework, no ORM, no dependency-injection container, no task queue, no
message broker, no serialization framework. Each was considered and each would
have hidden something this project exists to make visible. Dependency
injection is a constructor call in one file. The task queue is a bounded
priority queue with 20 µs operations. The message broker is a synchronous
port with two implementations behind it.

---

## Lessons learned

Ordered by how much they changed the way the work was done.

### 1. The architecture's real payoff was arrival speed, not elegance

Milestones 14 through 18 each added a capability — the crawl loop, durability,
robots, eventing, retry — and none required a boundary to move. Durability
arrived as a second implementation of an existing port. Retry arrived as a new
port plus an existing sink. The composition root changed by a line or two each
time.

That was the whole bet placed in milestone 1, and it paid. But the payoff was
not that the code looked nice; it was that **a capability could be added
without a period of not understanding the system**.

### 2. Boundaries that are not tested are opinions

Every architectural rule in this repository that survived twenty milestones is
one with a test behind it. The rules that existed only as prose drifted —
demonstrably, because the documentation-reconciliation pass in milestone 20
found a handbook describing directories that had never existed and a
README announcing a milestone two behind.

The strongest form turned out to be an **AST guard over a specific file**:
`CrawlerService` must not multiply a delay, must not name a status code, must
not read `.host`. Each of those encodes "this decision belongs elsewhere" in a
way that a reviewer's attention cannot be relied on to.

### 3. Documentation rots silently, so mechanise what can be mechanised

`scripts/check_docs.py` began in milestone 19 as a counter-checker and found
four real errors on its first run. Milestone 20 extended it, and the extension
immediately caught a stale milestone number and a roadmap entry describing
work that had shipped.

The lesson is the boundary of the technique rather than the technique itself:
**counts, names, links, and versions can be verified; prose cannot.** A
checker that pretended to verify "ownership is derived" would pass a document
that was wrong about everything that mattered. Checking the checkable and
being honest about the rest is what makes the gate trustworthy.

### 4. Verification finds what review does not

The compose stack in milestone 19 was written to demonstrate a working
cluster. Running it found a cold-start race that made a seeded node crawl
**nothing at all** against a fresh Redis, while reporting itself healthy —
648 iterations, zero pages, every probe green. Both the method's docstring and
the caller's described the correct behaviour. The code simply did not await
it, and every test passed because every test seeded a ring that was already
populated.

Reviewing the same lines again would not have found it. Running the thing did.

### 5. "Slow" is a hypothesis, not a fact

`test_one_hundred_thousand_dispatches` was documented across two milestones as
a known pathology: 4.8 s alone, 165–210 s in a full run. It was recorded, then
worked around, then recorded again.

It was never the scheduling work. It was pytest capturing 300,000 log records
that nothing asserted on. Three lines fixed it and returned three minutes to
every run. **A performance note that gets copied forward twice is a bug
someone decided not to investigate.**

### 6. Some features need a threat model before they need code

Canonical URL handling was deferred four times, and each deferral was correct.
The obvious implementation — treat the declared canonical as the deduplication
key — lets any page on the internet record an arbitrary URL as seen, in a
cluster-wide Bloom filter that **cannot delete**. One tag would bar one URL
from the crawl permanently.

Writing the threat model first produced a rule of one sentence — *a canonical
claim may only affect URLs on the host that made it* — that turned out to make
the implementation smaller rather than larger, and made three separate
properties (cycles terminate, claims never forward, ownership is unaffected)
fall out as consequences instead of needing to be arranged.

### 7. Absent collaborators beat permissive ones

Every optional capability is disabled by passing `None`, never by passing an
object that says yes to everything. A node not enforcing `robots.txt` has no
robots machinery at all. This started as tidiness and became a security
property when the canonical policy arrived: a policy object that could be
swapped for a permissive one is a security boundary with a seam in it.

### 8. Writing down *why* is worth more than writing down *what*

The docstrings here are long, and several are longer than the code they
describe. They earn it by recording the alternative that was rejected and the
reason — `nofollow` withholds the canonical too, and the paragraph says why
the plausible other choice was refused. Twenty milestones in, those paragraphs
were what made it possible to extend the system without re-deriving decisions
already taken.

### 9. A review by someone who has not just written it finds different things

The final release review was conducted on the finished repository as though
for the first time, and it found two things twenty milestones of work and
2,000 tests had not: a canonical claim could walk past `CRAWLER_MAX_DEPTH`
indefinitely, and nothing stopped the crawler being aimed at its own network.

Neither was subtle once seen. Both were invisible from inside the work,
because the tests written alongside a feature test the thing the author was
thinking about — the canonical tests never varied `max_depth`, because depth
was not what canonical handling was *about*. The general lesson is that
adjacency is where defects live: not in the feature, and not in the feature it
sits next to, but in the interaction nobody owns.

The cheap version of this is worth doing routinely. Read the change as though
you are trying to abuse it, and vary the setting the change did not mention.

---

## What is deliberately not here

Out of scope by design, and listed so the boundary stays visible: search
indexing, ranking, query processing, machine learning, JavaScript rendering,
browser automation, analytics platforms, and general-purpose task
orchestration. See [PRD.md](PRD.md) §5 for the reasoning on each.

Two things are defined and intentionally unused. `FrontierRepository` is a
port describing a domain-partitioned frontier store, reserved for future
extension; durability arrived through the `Frontier` port instead, because
what needed to survive a restart was the dispatch queue. Five event types
predate the subsystems that would have emitted them and were superseded before
those subsystems were built. Both are documented as decisions rather than left
to be discovered as oversights.

---

## Future work, outside current scope

None of this is required for the project to be complete. Each would strengthen
what exists without expanding what it is.

| Direction | What it would improve |
|---|---|
| Large-scale validation — thousands of domains, days of runtime | Evidence for the scalability claims, which today are argued from benchmarks of parts rather than measured on a whole |
| Frontier sharding within a node | Throughput on a node owning very many domains, where one priority queue is the shared structure |
| A query surface over the flight recorder | Time to diagnose, which today means reading a log stream |
| Reproducible container builds — digest-pinned bases, `SOURCE_DATE_EPOCH` | Verifiability of a build someone else produced |
| Per-domain frontier inspection | The question `FrontierRepository` was drawn to answer |

The bar for any of them is the one every milestone was held to: does it
strengthen the architecture, or only add to it?

---

## Reading order

| | |
|---|---|
| [README.md](../README.md) | Run it |
| [ARCHITECTURE_OVERVIEW.md](ARCHITECTURE_OVERVIEW.md) | See it |
| [Architecture.md](Architecture.md) | Understand why it is shaped this way |
| [ENGINEERING_HANDBOOK.md](ENGINEERING_HANDBOOK.md) | Understand the principles behind that |
| [PRD.md](PRD.md) | Understand what it is for |
| [CURRENT_PROJECT_STATE.md](CURRENT_PROJECT_STATE.md) | Know what exists |
| [CLAUDE.md](../CLAUDE.md) | Change something |
