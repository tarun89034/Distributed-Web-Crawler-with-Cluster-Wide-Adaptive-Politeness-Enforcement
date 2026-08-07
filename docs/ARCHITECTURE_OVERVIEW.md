# Architecture Overview

Every diagram in one place, with only enough prose to say what each is for.

This document answers *what the shapes are*. It does not answer *why they are
these shapes* — that is [`Architecture.md`](Architecture.md), which argues each
decision at length, or [`ENGINEERING_HANDBOOK.md`](ENGINEERING_HANDBOOK.md),
which states the principles the decisions follow. Read this one first; read
those when a diagram raises a question.

---

## 1. Layers

Five layers, dependencies pointing inward. The arrows are import directions,
and no arrow points the other way.

```
                    ┌─────────────────────┐
                    │    Presentation     │   CLI, ring visualizer
                    └──────────┬──────────┘
                               │
                    ┌──────────▼──────────┐
                    │     Application     │   13 services; workflows only
                    └──────────┬──────────┘
                               │
                    ┌──────────▼──────────┐
                    │     Core Domain     │   models, value objects, events
                    └──────────▲──────────┘
                               │
                    ┌──────────┴──────────┐
                    │  Ports (Protocols)  │   29 in core.interfaces
                    └──────────▲──────────┘
                               │
                    ┌──────────┴──────────┐
                    │   Infrastructure    │   adapters; the only layer with
                    └─────────────────────┘   third-party imports

         ┌───────────────────────────────────────────────┐
         │  Bootstrap — the composition root.            │
         │  Depends on everything, because it only       │
         │  wires. Nothing else constructs anything.     │
         └───────────────────────────────────────────────┘
```

Two properties are load-bearing and each is guarded by a test:

- **`core` imports no infrastructure**, and neither `core` nor `application`
  imports a storage library. Delete `infrastructure` and the domain still
  compiles.
- **Composition happens once.** No package outside `bootstrap` constructs an
  adapter.

---

## 2. Subsystem relationships

Who talks to whom, and through which port. Every arrow crossing into
infrastructure crosses a `typing.Protocol`.

```
                          ┌──────────────────┐
                          │  CrawlerService  │  one iteration, orchestrated
                          └────────┬─────────┘
        ┌──────────┬───────────────┼───────────────┬──────────────┐
        │          │               │               │              │
        ▼          ▼               ▼               ▼              ▼
  ┌──────────┐ ┌────────┐   ┌────────────┐  ┌────────────┐ ┌────────────┐
  │Scheduler │ │Robots  │   │  Fetcher   │  │ Canonical  │ │  Retry     │
  │ Service  │ │Policy  │   │            │  │  Policy    │ │  Policy    │
  └────┬─────┘ └───┬────┘   └─────┬──────┘  └─────┬──────┘ └─────┬──────┘
       │           │              │               │              │
       ▼           ▼              ▼               ▼              ▼
  ┌─────────┐  ┌───────┐    ┌──────────┐    ┌─────────┐   ┌──────────┐
  │Frontier │  │Caching│    │ Aiohttp  │    │SameHost │   │Exponential│
  │ local / │  │Robots │    │ Fetcher  │    │Canonical│   │  Backoff  │
  │ durable │  │Policy │    │          │    │ Policy  │   │           │
  └─────────┘  └───────┘    └──────────┘    └─────────┘   └──────────┘
       │
       ▼
  ┌────────────────┐        ┌───────────────────┐
  │  Politeness    │◀───────│ every reason a    │  token bucket
  │  Controller    │        │ domain waits      │  Retry-After
  └────────────────┘        └───────────────────┘  Crawl-delay
       the longest of them wins, never the shortest  retry backoff

  ┌───────────────┐   ┌──────────────┐   ┌─────────────────┐
  │ Deduplication │──▶│ BloomReposit-│──▶│ Redis           │
  │   Service     │   │ ory (port)   │   │ check-and-add   │
  └───────────────┘   └──────────────┘   └─────────────────┘

  ┌───────────────┐   ┌──────────────┐   ┌─────────────────┐
  │   Routing     │──▶│ Ownership    │──▶│ Consistent hash │
  │   Service     │   │ Resolver     │   │ ring (local)    │
  └───────┬───────┘   └──────────────┘   └─────────────────┘
          │ remote
          ▼
  ┌───────────────┐   ┌──────────────┐
  │  Forwarding   │──▶│ Forwarding   │──▶  POST /enqueue on the owning node
  │   Service     │   │ Transport    │
  └───────────────┘   └──────────────┘
```

Three of these are **policies**, and they share a shape worth naming: each
answers one question about one input, holds no crawl state, and never acts on
its own answer.

| Policy | Answers |
|---|---|
| Robots | *May this URL be fetched at all?* |
| Canonical | *May this page's claim about its address be believed?* |
| Retry | *Should this failure be attempted again, and when?* |

---

## 3. Runtime pipeline

One iteration of `CrawlerService.crawl_once()`. Every URL takes this path;
there are no special cases and no shortcuts.

```
  discovered URL
        │
        ▼
   normalise ──────────────────────── one canonical spelling
        │
        ▼
   deduplicate ───────────────────── cluster-wide, atomic
        │  new
        ▼
   resolve owner ─────────────────── local ring, derived
        │
    ┌───┴────────────────┐
  local                remote
    │                    │
    ▼                    ▼
  frontier          forward to owner
  (journalled            POST /enqueue
   when durable)
    │
    ▼
  schedule ──▶ politeness gate ──▶ robots ──▶ fetch
                     ▲                │          │
                     │             denied        ▼
              retry backoff          │      rate feedback
                     │          iteration        │
              retry decision ◀── ends            ▼
                     │                         parse
              requeue (attempt+1)                │
                                    ┌────────────┴────────────┐
                                    ▼                         ▼
                            discovered links          canonical claim
                                    │                         │
                                    │                    ┌────▼────┐
                                    │                    │ policy  │
                                    │                    └────┬────┘
                                    │              same host  │  foreign host
                                    │                    ┌────┴────┐
                                    │                    ▼         ▼
                                    └──────────────▶  rejoin    refused,
                                                      the head   counted,
                                                                 published
```

Three placements of the robots check, the retry decision, and the canonical
check are each the only point that works:

- **Robots** sits after dispatch and before fetch — outside the scheduler's
  suspension-free window, on the one path every URL takes, and on the node
  that owns the domain.
- **Retry** sits on the far side of the fetch, and reaches the pipeline twice:
  the entry is resubmitted with its attempt advanced, and the backoff is
  registered with the gate the *next* dispatch consults.
- **Canonical** sits beside the discovered links, and rejoins at the head. It
  never reaches a frontier without passing deduplication, which is what makes
  cycles terminate.

`CrawlLoop` (infrastructure) repeats this across a bounded worker pool and owns
every timer and sleep. The application layer owns none.

---

## 4. Ownership model

The property the whole distributed design rests on: **ownership is derived,
never stored.**

```
   cluster membership              (observed from Redis heartbeats)
          │
          ▼
   consistent hash ring            built locally, on every node,
          │                        128 virtual nodes per real node
          ▼
   owner_for(domain) ─────────────▶ NodeID
```

```
  node-a ────┐                    Every healthy node runs the same
  node-b ────┼──▶ same ring ──▶   algorithm over the same membership,
  node-c ────┘                    so all three compute identical owners
                                  without exchanging a single message.
```

What this buys, and what it costs:

- **No coordinator, no leader, no consensus, no ownership migration
  protocol.** A node failing means the ring is rebuilt without it, and its
  domains move because the arithmetic moved them.
- **Rebalancing is proportional.** Adding an *n*-th node moves roughly `1/n`
  of the keyspace, not all of it — the reason consistent hashing is used
  rather than `hash(domain) % node_count`.
- **The cost is that ownership can be briefly inconsistent** while nodes
  observe a membership change at slightly different moments. The crawler
  accepts that: the consequence is a URL fetched twice, and deduplication
  already bounds it.

Ownership is **never** persisted, transferred, or synchronised. A design that
appeared to need any of those would be the wrong design.

---

## 5. Event flow

Events describe what happened. Nothing about the crawl depends on who heard.

```
  application service
        │  publish(event)                  ← synchronous port, by design:
        ▼                                    the inspect-to-consume window
  ┌──────────────────┐                       has no suspension point
  │  EventPublisher  │  (port)
  └────────┬─────────┘
           │
     ┌─────┴─────────────────────┐
     ▼                           ▼
┌──────────────┐        ┌──────────────────┐
│ Inline       │        │ Queued           │  bounded FIFO, single
│ Dispatcher   │        │ Dispatcher       │  background drain task
└──────┬───────┘        └────────┬─────────┘
       │                         │  drops the NEWEST on overflow,
       └───────────┬─────────────┘  and counts every drop
                   ▼
        ┌──────────────────────┐
        │     subscribers      │
        ├──────────────────────┤
        │ MetricsSubscriber    │  counts by type
        │ LoggingSubscriber    │  one uniform record per event
        │ DiagnosticsSubscriber│  flight recorder, last 256
        └──────────────────────┘
```

Both dispatchers preserve publication order exactly. The queue drops the
newest rather than the oldest, because **an observability queue must never
apply backpressure to the crawl it observes**.

A subscriber's exception is counted, logged loudly once and quietly on
repeats, and goes no further. It is never awaited, and nothing downstream
reads what it did. `CRAWLER_EVENTS_ENABLED=false` builds no dispatch machinery
at all.

One iteration of a completed crawl publishes exactly this sequence:

```
URLDequeued → FetchCompleted → ParseCompleted → URLAccepted → URLDiscovered → URLQueued
```

`URLAccepted` precedes `URLDiscovered` because deduplication is asked about the
whole page's links at once, before the per-link placement loop runs.

---

## 6. Recovery flow

Failure detection observes; recovery reconstructs. Neither moves ownership,
because nothing can.

```
  ┌────────────────┐
  │   heartbeat    │  each node publishes its own state, on its own timer
  │   publication  │
  └───────┬────────┘
          ▼
  ┌────────────────┐
  │   membership   │  "which nodes can I currently see?"
  │   observation  │   — an observation, never a judgement
  └───────┬────────┘
          ▼
  ┌────────────────┐
  │   snapshot     │  immutable; a newer one replaces it
  └───────┬────────┘
          ▼
  ┌────────────────┐
  │     diff       │  what changed since the last snapshot
  └───────┬────────┘
          ▼
  ┌────────────────┐
  │    failure     │  "does the evidence mean a node is gone?"
  │   detection    │   — interpretation, and nothing else
  └───────┬────────┘
          ▼
     HEALTHY ──▶ SUSPECTED ──▶ UNAVAILABLE ──▶ RECOVERED
                                    │
                                    ▼
  ┌────────────────┐
  │   recovery     │  "should the ring be rebuilt?"
  │  coordinator   │
  └───────┬────────┘
          ▼
  ┌────────────────┐
  │  ring rebuild  │  from current healthy membership
  └───────┬────────┘
          ▼
  ┌────────────────┐
  │   ownership    │  changed by arithmetic. No queue is migrated,
  │    updated     │  no table is copied, no peer is told.
  └────────────────┘
```

Recovery is deliberately **conservative**: only sustained observations move
ownership, because a ring that rebuilt on every missed heartbeat would
oscillate, and stability is worth more than reacting one interval sooner.

A **graceful** shutdown withdraws its heartbeat, which turns a departure peers
would have to *detect* into one they simply observe — rebalancing in one
observation rather than after the full unavailability threshold.

---

## 7. Node lifecycle

Outward on the way up, inward on the way down. Reversing any pair breaks the
one before it.

```
  startup:   validate ──▶ probes ──▶ cluster observation ──▶ recover
                                                              frontier
                                                                 │
                                                                 ▼
                                                          seed ──▶ crawl

  shutdown:  quiesce ──▶ drain ──▶ flush ──▶ close
             stop      let         write     release
             generating in-flight  out what  what the
             work       finish     survives  earlier
                                             phases used
```

Two orderings here were bought with a defect each:

- **Cluster observation completes before seeding.** Both schedulers run their
  first tick "immediately", but immediately means when the event loop gets
  round to it — and a node that seeded first resolved ownership against an
  empty ring, dropped every seed, and then polled an empty frontier forever
  while reporting itself healthy. The first heartbeat and first observation
  are now awaited before the loops start.
- **Frontier recovery precedes seeding**, so a restart resumes its queue
  rather than putting a fresh seed list in front of it.

---

## Where to read next

| Question | Document |
|---|---|
| Why is it built this way? | [Architecture.md](Architecture.md) |
| What principles govern changes? | [ENGINEERING_HANDBOOK.md](ENGINEERING_HANDBOOK.md) |
| What exists right now? | [CURRENT_PROJECT_STATE.md](CURRENT_PROJECT_STATE.md) |
| What is it for? | [PRD.md](PRD.md) |
| How do I run it? | [Deployment.md](Deployment.md) |
| How do I operate it? | [Operations.md](Operations.md) |
| Something is broken | [Runbooks.md](Runbooks.md) |
