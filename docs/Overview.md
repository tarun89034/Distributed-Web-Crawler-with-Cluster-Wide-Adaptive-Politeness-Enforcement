# Overview

A short tour, for somebody who has to operate this rather than change it.
[Architecture.md](Architecture.md) is the long form and explains *why* each
decision was made; this explains *what there is* and how the pieces fit.
[ARCHITECTURE_OVERVIEW.md](ARCHITECTURE_OVERVIEW.md) is the same territory as
diagrams, if that is how you prefer to read.

## What it is

A horizontally scalable web crawler. Nodes are identical, share nothing but a
Redis instance, and divide the web between them by consistent hashing over
domain names. Adding a node moves about `1/N` of domains onto it; removing
one moves its domains onto the survivors. Nothing else changes hands.

## What one node holds

```
┌─────────────────────────────────────────────────────────────┐
│ node                                                         │
│                                                              │
│  ConsistentHashRing ──▶ who owns this domain?  (local, ~2µs) │
│  LocalFrontier      ──▶ what to crawl next     (in memory)   │
│  PolitenessController ▶ may it go now?         (token bucket)│
│  RateController     ──▶ how fast, per domain   (AIMD)        │
│  FailureDetector    ──▶ which peers are alive                │
│  ForwardingServer   ──▶ POST /enqueue          (from peers)  │
│  OperationalServer  ──▶ /health /ready /metrics              │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼
                    ┌──────────────────┐
                    │ Redis            │
                    │  ring:nodes      │  cluster membership
                    │  heartbeat:{id}  │  liveness, with a TTL
                    │  domain_rate:{d} │  token-bucket state
                    │  crawler:seen-urls│ Bloom filter of URLs
                    └──────────────────┘
```

Redis holds **facts that must be shared** and nothing else. Who owns
`example.com` is a *conclusion* — a pure function of membership — so it is
computed locally on every node and stored nowhere. That is why ownership
survives a Redis outage: the ring a node holds in memory still answers.

## The path of one URL

```
discovered
    │
    ▼  normalise (one canonical form, cluster-wide)
    ▼  seen before?  ── yes ──▶ dropped        Bloom filter, shared
    │ no
    ▼  who owns it?                            local ring, no round trip
    │
    ├── this node ──▶ LocalFrontier ──▶ politeness gate ──▶ fetch ──▶ parse
    │                                                                   │
    └── another node ──▶ ForwardingEnvelope ──▶ POST /enqueue ──▶ (their frontier)
                                                                        │
                                        discovered URLs ────────────────┘
```

Each response feeds back into the rate controller: prompt successes raise
the domain's rate a step, and throttling, errors, timeouts, or a
`Retry-After` halve it immediately.

## What the cluster does on its own

Two loops per node, both on timers, neither on the crawl path.

**Heartbeat** — every `CRAWLER_HEARTBEAT_INTERVAL_SECONDS`, the node writes
one key with a TTL. Liveness is key existence, so a node that stops
publishing disappears with no reaper process and no clock comparison between
machines.

**Observation and recovery** — every
`CRAWLER_HEARTBEAT_MONITOR_INTERVAL_SECONDS`, the node reads every heartbeat,
concludes which peers are healthy, and rebuilds its ring from the healthy
ones. A node that goes quiet is **suspected** first and **unavailable**
second; only the second removes it from the ring.

Nothing migrates a domain. Membership changes, every node recomputes the same
ring, and ownership follows. That is why there is no consensus, no leader,
and no distributed lock anywhere in this system.

## The layers

```
bootstrap/          composition root — the only place objects are wired
  presentation/     CLI, ring visualizer
    infrastructure/ adapters: redis, http, hashing, scheduling, observability
      application/  services orchestrating the domain through ports
        core/       models, value objects, events, exceptions, ports
```

Outer layers import inner ones, never the reverse. `core` has **zero
third-party imports** — it can be read, tested, and reasoned about with no
Redis, no event loop, and no network.

Every boundary is a `typing.Protocol` in `core.interfaces`. That is what let
the constant rate policy be swapped for an adaptive one, and the ring be
rebuilt on failure, without a line changing in the scheduler.

## What drives the crawl

One loop per node, and it is deliberately thin. `CrawlerService.crawl_once()`
runs a single iteration — take the next URL from the scheduler, fetch it, tell
the rate controller what the response implies, parse it, ask deduplication
which links are new, route each of those to its owner — and returns a
`CrawlOutcome` saying what happened. It never sleeps and never loops.

`CrawlLoop` repeats it. It owns the worker pool (`CRAWLER_MAX_CONCURRENT_FETCHES`
workers, which is what bounds concurrency — there is no second limiter), the
idle wait, and the stop. When a worker finds nothing dispatchable it waits
until the instant politeness says a domain is next eligible, capped at five
seconds so work forwarded from a peer is picked up promptly.

**A failure in one stage never reaches another.** An unreachable host, an
unparseable document, a full frontier, and a peer with no configured address
are each contained where they happen and reported in the outcome. The loop
carries on; a node with ten thousand URLs does not stop for one of them.

Seeds enter through `CRAWLER_SEED_URLS` or `crawler crawl --seed URL`, and go
through routing like any discovered link — so every node in a cluster can be
given the same seed list and each seed is still crawled exactly once, by
whichever node owns it.

## What survives a restart

With `CRAWLER_FRONTIER_DURABLE=true`, the queue does. Every change to it is
journalled to a SQLite file as it happens, and at startup — before seeding —
the node replays that journal in arrival order and carries on. A crash, a
`SIGKILL`, and an orderly stop all recover the same way, because the journal
is written continuously rather than saved on the way out.

```
enqueue ──▶ journal ──▶ in-memory queue        (disk first, so a crash
                                                cannot lose an accepted URL)
take    ──▶ pending ──▶ in-flight              (one transaction; a crash
                                                cannot lose it between the two)
restart ──▶ in-flight ──▶ pending ──▶ replay   (nothing was in flight when a
                                                process started, so it is work
                                                to do again)
```

Ordering, ageing, priority, and capacity are unchanged: the durable frontier
delegates all four to the same in-memory queue that has always decided them,
and only adds a journal. Reads — including `peek_candidates`, which runs on
every dispatch — touch no storage at all.

Delivery is **at-least-once**. Nothing tells the frontier when an iteration
finished, so a crash restores every genuinely in-flight URL plus a bounded
number that had in fact completed, and those are fetched again. The
alternative — forgetting a dispatched URL — is permanent, because
deduplication has already recorded it and no later page can reintroduce it.

Without durability the frontier is in memory and a restart discards it: the
URLs are not lost to the *crawl*, since peers rediscover them, but the work of
finding them is, and `crawler serve` reports how many it dropped.

## Web standards

The crawler obeys `robots.txt`. A host's rules are retrieved once per origin
per hour, held in a bounded per-node cache, and consulted between dispatch and
fetch — so a forbidden URL is never requested. `Disallow`, `Allow`,
longest-match precedence, `*` and `$` wildcards, and per-agent groups are all
honoured, and a `Crawl-delay` becomes a third brake in the politeness gate
beside `Retry-After` and the token bucket, with a domain waiting for whichever
is longest.

A `robots.txt` that answers `404` restricts nothing. One that answers `5xx`, or
cannot be reached at all, **withholds its whole host** until the cache entry
expires — RFC 9309's guidance, and configurable via
`CRAWLER_ROBOTS_ON_UNREACHABLE` for deployments crawling their own
infrastructure.

`<meta name="robots">` is obeyed where it means something here: `nofollow`
withholds a page's links from placement, and `noindex` is recorded and acted on
nowhere, because this crawler maintains no index to exclude a page from.
`<link rel="canonical">` remains recorded and unused; deciding what it should
mean for deduplication is its own milestone.

Enforcement is **on by default** — the only switch in this system whose default
is the strict position.

## Events

Forty-one domain events describe what the crawler does — a URL discovered, a
page fetched, a node suspected, a ring rebuilt, a retry scheduled. Nine
application services publish **twenty-six** of them through one port; a
dispatcher in infrastructure carries those to subscribers.

The other fifteen are not on the stream, and the distinction matters when
reading it. Ten are constructed inside adapters — a token consumed, a rate
increased — and reach a log record only, because publishing is an
application-layer act and widening that needs the same port passed one layer
down rather than a new seam. Five are defined and constructed nowhere at all,
superseded by more specific events before the subsystems that would have
emitted them were built.

Three subscribers ship built in. One **counts** events by type, which is what
turns "a thousand events happened" into "nine hundred pages fetched and a
hundred fetches failed". One **logs** every event in a single uniform shape
under `crawler.events.stream`, at DEBUG, so a log pipeline can parse the stream
without knowing each service's own fields. One is a **flight recorder**: the
most recent 256 events in memory, in order, surviving log rotation and level
filtering, for reading backwards from a fault.

Delivery is inline by default — subscribers are in-process counters costing
microseconds, and inline means a metric read straight after a publish already
includes it. `CRAWLER_EVENTS_ASYNC=true` defers delivery to a background task
over a bounded queue instead, so a slow subscriber costs backlog rather than
crawl time.

**A subscriber cannot affect the crawl.** Its exceptions are counted, logged,
and contained; it is never awaited; and the publish port is synchronous, so no
publish site can introduce a suspension point into a path that must not have
one. Events describe what happened, and nothing about what happens next depends
on who heard.

## Retrying a failed fetch

A fetch that fails transiently is tried again. Which failures count, how many
attempts are permitted, and how long to wait are all one component's answer —
the `RetryPolicy` port, implemented by an exponential backoff with jitter in
infrastructure. The crawl orchestrator builds a `FetchFailure`, asks, and
carries out the answer; it multiplies nothing and compares nothing.

Connection failures are retried, and so are the statuses that mean *not now*:
`408`, `425`, `429`, `500`, `502`, `503`, `504`. A `404` is not, nor a redirect
loop, an oversized body, or a document that would not parse — those are answers
about the resource, and asking again produces the same one.

**The attempt count lives on the queue entry.** That is the whole of the state
design: a queued entry is the only thing that survives a restart, so a count
held anywhere else would reset on recovery and let a permanently unreachable
host be retried from scratch forever. It is bounded by construction too — one
integer per queued URL, gone when the URL is.

**The wait is the politeness controller's fourth brake**, beside `Retry-After`,
`Crawl-delay`, and the token bucket, and a domain still waits for the longest
of them. Nothing new sleeps or holds a timer; the existing gate already knows
how to hold a domain and how to tell an idle worker when to wake.

The backoff is a floor rather than a schedule. A retried URL re-enters at the
back of its priority class, so it is attempted *no sooner than* the deadline
rather than exactly at it — and the domain, not only the URL, is held, which is
the same call `Retry-After` already made. A host that just timed out is
evidence about the host.

Retrying is **on by default**: unlike durability it costs nothing while nothing
is failing. `CRAWLER_RETRY_ENABLED=false` removes the machinery entirely, and a
node without it behaves exactly as one did before the milestone — including
handing a `503` to the parser like any other response.

## Canonical URLs

A page may declare `<link rel="canonical" href="…">` to say where its content
really lives. The crawler acts on that, under one rule:

> A canonical claim may only affect URLs on the host that made it.

A same-host claim is believed and the named URL enters the crawl as an
ordinary discovery — normalised, deduplicated, routed, queued, exactly like a
link. A claim naming another host is refused, counted, and logged.

**That rule is a security boundary, and there is no setting that relaxes it.**
The reason is worth one paragraph, because the alternative looks harmless. The
natural implementation is to treat the declared URL as the deduplication key
for the page just fetched — the crawler has this content, so mark the
canonical form as seen. That hands any page on the internet the power to
record an *arbitrary* URL as seen, in a Bloom filter that is shared across the
cluster and **cannot delete**. One tag would bar one URL from the crawl
permanently.

Comparison is on the host, not the whole origin, so an `http` page may name
its `https` self — the commonest honest use of the tag. There is no
public-suffix list, so `a.example.com` and `example.com` are different hosts
and a claim across them is refused. The conservatism runs in the direction
that costs coverage rather than the direction that costs safety.

Three useful properties fall out of placing an honoured claim through the
normal pipeline rather than writing it into a frontier: two pages naming each
other terminate, because deduplication ends it; an honoured claim never
forwards, because same host means same owner; and the link counters stay
honest, because the claim is placed beside the page's links rather than
counted among them.

`nofollow` withholds the canonical too. A page that asked for none of its
outbound references to be taken up should not have one taken up.

On by default, at about 9 µs per page. `CRAWLER_CANONICAL_ENABLED=false`
records the claim and acts on it nowhere.

## What is deliberately not built

Everything on the roadmap is delivered. What remains absent is absent by
decision, and the decisions are argued in [PRD.md](PRD.md) §5.

| Not built | Why |
|---|---|
| An index, ranking, or query surface | This is a crawler. Consuming crawl output is a different system with different problems. |
| JavaScript rendering | A browser engine is a different engineering problem, and would put one in the fetch path. |
| Cross-host canonical claims | Not an omission — a refusal. Honouring one would let any page bar arbitrary URLs from the crawl permanently. See [Architecture.md](Architecture.md#canonical-url-handling). |
| Machine learning of any kind | Nothing here needs it, and it would obscure what the project is for. |

## Where to go next

| Question | Document |
|---|---|
| How do I deploy this? | [Deployment.md](Deployment.md) |
| How do I run it day to day? | [Operations.md](Operations.md) |
| Something is broken. | [Runbooks.md](Runbooks.md) |
| What happens when a node dies? | [FailureRecovery.md](FailureRecovery.md) |
| How fast is it? | [Benchmarks.md](Benchmarks.md) |
| *Why* is it built this way? | [Architecture.md](Architecture.md) |
