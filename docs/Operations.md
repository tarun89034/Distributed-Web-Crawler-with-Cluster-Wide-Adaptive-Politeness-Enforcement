# Operations Guide

Running a cluster day to day: what to look at, what the numbers mean, and
what to do when they move.

For a specific fault, go straight to the [Runbooks](Runbooks.md).

## The commands

```sh
crawler check-config   # does the configuration load?           exit 1 if not
crawler validate       # is this node fit to start?             exit 1 if not
crawler serve          # run the node until SIGTERM
crawler status         # health, readiness, and metrics, once
crawler ring           # this node's view of the keyspace
```

Every command exits `0` on success, `1` on a failure worth acting on, and `2`
on a bad command line. They are meant to be used from scripts as much as from
a terminal.

`crawler status` reads the same numbers the HTTP endpoints serve, but reads
them directly. That matters when the endpoint is the thing that is broken,
and it works on a node that is not serving at all.

## The endpoints

| Path | Answers | Failure means |
|---|---|---|
| `/health` | Is this process working? | Restart it |
| `/ready` | Has it finished starting? | Stop sending it work |
| `/metrics` | Everything measurable | — |

`/metrics` serves Prometheus text by default and JSON with `?format=json`.

### Reading `/health`

Three statuses, and the middle one carries the most information.

| Status | HTTP | Meaning |
|---|---|---|
| `healthy` | 200 | Everything it depends on is working. |
| `degraded` | 200 | Something is wrong and the node still does useful work. |
| `unhealthy` | 503 | It cannot do its job. |

`degraded` answers `200` deliberately. The commonest cause is a Redis outage,
and a node in that state is still crawling the domains it holds and still
accepting forwarded envelopes — because ownership is computed locally rather
than looked up. Failing the probe would restart every node in the cluster
simultaneously for a fault in a component none of them contains.

Each check carries a sentence saying what was found, and a failing check
carries a remedy pointing at the relevant runbook.

### Reading `/ready`

Four conditions: repositories answering, background loops running, the
forwarding endpoint listening, and at least one heartbeat published. Two of
them can be *skipped* — a node with no peers has no forwarding transport to
bring up — and a skipped condition counts as satisfied, because waiting on an
unused subsystem would never resolve.

A node is **not ready** while it is still starting, and **stays ready** while
it is degraded. That asymmetry is the whole point of having two endpoints.

## What to watch

### The four that matter most

| Metric | Watch for | Runbook |
|---|---|---|
| `crawler_cluster_unavailable_nodes` | Any non-zero value | [Node unavailable](Runbooks.md#node-unavailable) |
| `crawler_bloom_false_positive_rate` | Above `CRAWLER_BLOOM_FALSE_POSITIVE_RATE` | [High Bloom occupancy](Runbooks.md#high-bloom-occupancy) |
| `crawler_adaptive_domains_at_minimum` | Sustained non-zero | [429 storms](Runbooks.md#429-storms) |
| `crawler_frontier_oldest_entry_seconds` | Rising without limit | [High latency](Runbooks.md#high-latency) |
| `crawler_robots_fetch_failures_total` | Rising while denying on unreachable | [Robots denials](Runbooks.md#robots-denials) |
| `crawler_events_dropped_total` | Any non-zero value | [Event dispatch backlog](Runbooks.md#event-dispatch-backlog) |
| `crawler_event_subscriber_failures_total` | Rising with the stream | [Event dispatch backlog](Runbooks.md#event-dispatch-backlog) |
| `crawler_retries_exhausted_total` | Rising while `crawler_retry_successes_total` is flat | [Retries not recovering](Runbooks.md#retries-not-recovering) |

### Everything exposed

**Crawl progress**

These answer *is this node doing its job*, as distinct from the frontier
gauges below, which answer *does it have anything to do*. A deep frontier
beside a flat `crawler_pages_fetched_total` is the failure the two make
visible together and neither shows alone.

Absent entirely on a node that is not running a crawl loop. That is
deliberate: reporting zeros would make a coordination-only node
indistinguishable from a crawling node that has fetched nothing, which is
precisely the alarming case.

| Metric | Kind | Meaning |
|---|---|---|
| `crawler_pages_fetched_total` | counter | Responses obtained, whatever their status |
| `crawler_pages_failed_total` | counter | Iterations that ended in a failure of any stage |
| `crawler_crawl_iterations_total` | counter | Turns of the loop, idle ones included |
| `crawler_crawl_idle_iterations_total` | counter | Turns that found nothing dispatchable |
| `crawler_links_discovered_total` | counter | Links seen in parsed documents, repeats included |
| `crawler_links_accepted_total` | counter | Of those, the ones deduplication called new |
| `crawler_links_routed_total` | counter | New links queued on this node |
| `crawler_links_forwarded_total` | counter | New links handed to the node that owns them |
| `crawler_links_dropped_total` | counter | Discovered links that reached no frontier at all |
| `crawler_crawl_in_flight` | gauge | Iterations executing right now |
| `crawler_crawl_workers` | gauge | Iterations this node will run at once |
| `crawler_fetch_seconds_mean` | gauge | Mean fetch time across every page fetched |
| `crawler_pages_robots_denied_total` | counter | Dispatched URLs never requested, because `robots.txt` forbids them |
| `crawler_pages_nofollow_total` | counter | Pages whose links were withheld on the page's own instruction |
| `crawler_pages_noindex_total` | counter | Pages declaring `noindex`. Recorded only — there is no index |
| `crawler_canonical_honoured_total` | counter | Canonical claims believed: a page named another URL on its own host |
| `crawler_canonical_placed_total` | counter | Of those, the ones that queued a URL |
| `crawler_canonical_rejected_total` | counter | Claims refused for naming a host the page does not serve |
| `crawler_canonical_self_referential_total` | counter | Claims naming the page itself. The ordinary case |

**`crawler_canonical_rejected_total` is the security counter.** Every refusal
has one cause — a page claiming a URL on a host it does not serve — and the
crawler refuses it because honouring such a claim would let one page bar
arbitrary URLs from the crawl permanently. A steady trickle is unremarkable:
syndicated content and misconfigured CDNs both produce cross-host canonicals
honestly. A *single host* driving it upward is worth looking at, and the
`CanonicalRejected` event carries the URL that was claimed, which a counter
cannot.

`canonical_placed_total` being lower than `canonical_honoured_total` is normal
rather than a fault: it means the named URL had been seen already, which is
what happens on a site the crawler has worked through.

`rate(crawler_crawl_idle_iterations_total[5m])` climbing towards
`rate(crawler_crawl_iterations_total[5m])` means the node has caught up with
its frontier — normal for a small crawl, and worth investigating on a large
one, where it usually means work is going to peers instead.

**Retrying**

Absent on a node that is not retrying, or not crawling. Zeros here would say
"this node retries and has never needed to", which is a different claim from
"this node does not retry".

| Metric | Kind | Meaning |
|---|---|---|
| `crawler_retries_scheduled_total` | counter | Failed fetches requeued for another attempt |
| `crawler_retries_exhausted_total` | counter | URLs given up after their last permitted attempt |
| `crawler_retry_attempts_total` | counter | Iterations that were themselves repeat attempts |
| `crawler_retry_successes_total` | counter | Repeat attempts that went on to fetch and place a page |
| `crawler_retry_failures_total` | counter | Repeat attempts that failed again |
| `crawler_retry_queue_depth` | gauge | Retries scheduled and not yet come back round |
| `crawler_retry_delay_seconds_mean` | gauge | Mean backoff scheduled across every retry ordered |
| `crawler_retry_max_attempts` | gauge | Attempts this node permits per URL, the first included |

**The pair to read together is `retry_successes_total` against
`retries_exhausted_total`.** The first is the feature working. The second is
requests spent to conclude a host is down. A node where the second grows and
the first does not is paying `max_attempts` times over for every failure and
recovering nothing — see [Retries not recovering](Runbooks.md#retries-not-recovering).

**Frontier durability**

Absent on a node with an in-memory frontier — reporting zeros would say
"durability is working and nothing is stored", which is the opposite of the
truth. The recovery figures do not change after startup, and that is what
makes them worth keeping: a node reporting a large
`crawler_frontier_recovered_total` restarted with work outstanding, and one
reporting zero came up clean, long after the startup log has rolled away.

| Metric | Kind | Meaning |
|---|---|---|
| `crawler_frontier_durable` | gauge | `1` when queued work survives the process |
| `crawler_frontier_enqueued_total` | counter | URLs accepted since this process started |
| `crawler_frontier_dequeued_total` | counter | URLs dispatched since this process started |
| `crawler_frontier_storage_bytes` | gauge | Disk occupied by the journal |
| `crawler_frontier_in_flight_journalled` | gauge | Dispatched URLs a crash would restore |
| `crawler_frontier_recovered_total` | counter | URLs restored at startup |
| `crawler_frontier_reclaimed_in_flight_total` | counter | Of those, ones dispatched but never confirmed finished — some are fetched a second time |
| `crawler_frontier_recovery_seconds` | gauge | How long recovering the journal took |

**Robots enforcement**

Absent on a node that is not enforcing, or that has not crawled yet. Reporting
zeros there would say "enforcement is running and has denied nothing", which is
precisely the claim an operator must not be able to read off a node enforcing
nothing at all.

| Metric | Kind | Meaning |
|---|---|---|
| `crawler_robots_evaluations_total` | counter | URLs the policy has been asked about |
| `crawler_robots_allowed_total` | counter | Of those, the ones it permitted |
| `crawler_robots_denied_total` | counter | Of those, the ones it refused |
| `crawler_robots_cache_hits_total` | counter | Answered from rules already held |
| `crawler_robots_cache_misses_total` | counter | Had to wait for a retrieval |
| `crawler_robots_requests_total` | counter | Retrievals actually issued |
| `crawler_robots_fetch_failures_total` | counter | Retrievals producing no usable rules |
| `crawler_robots_evictions_total` | counter | Origins dropped to stay inside the cache bound |
| `crawler_robots_cached_origins` | gauge | Origins whose rules this node holds |
| `crawler_robots_cache_hit_ratio` | gauge | Fraction of evaluations needing no retrieval |
| `crawler_crawl_delay_active` | gauge | Held origins asking for an interval between requests |
| `crawler_crawl_delay_domains` | gauge | Domains the politeness gate is pacing because of one |

`crawler_robots_requests_total` below `crawler_robots_cache_misses_total` is
the single-flight collapse working: several workers wanted one host's rules and
one request served them all.

A rising `crawler_robots_evictions_total` means the crawl spans more origins
than `CRAWLER_ROBOTS_CACHE_SIZE` holds, so rules are being re-retrieved. Raise
the bound; each entry is a few hundred bytes.

`crawler_robots_fetch_failures_total` is the one to alert on. Under the default
`CRAWLER_ROBOTS_ON_UNREACHABLE=deny`, every failure withholds a whole host
until its cache entry expires — see the
[robots denials runbook](Runbooks.md#robots-denials).

**Event dispatch**

Absent on a node with eventing disabled. Two families: the dispatcher's own
counters say whether the *plumbing* is healthy, and `crawler_events_observed_total`
says what the stream actually *carried*.

| Metric | Kind | Meaning |
|---|---|---|
| `crawler_events_published_total` | counter | Events accepted from publishers |
| `crawler_events_dispatched_total` | counter | Events delivered to the subscriber list |
| `crawler_events_dropped_total` | counter | Events discarded at a full queue. Always zero inline |
| `crawler_event_queue_depth` | gauge | Events accepted and not yet delivered |
| `crawler_event_dispatch_seconds_total` | counter | Time spent delivering, summed |
| `crawler_event_queue_wait_seconds_total` | counter | Time events spent queued, summed. Zero inline |
| `crawler_event_subscriber_handled_total` | counter | Per subscriber, events processed without raising |
| `crawler_event_subscriber_failures_total` | counter | Per subscriber, events it raised on |
| `crawler_event_subscriber_seconds_total` | counter | Per subscriber, time spent inside it |
| `crawler_events_observed_total` | counter | Events observed, labelled by event type |

`crawler_events_observed_total` is the narrative metric. A thousand
`FetchCompleted` and a thousand `FetchFailed` are the same number of events and
very different crawls, and this is the only place that distinction appears.
Event type names are a bounded label set — a few dozen classes, changing only
with a code change — which is why the label is safe here where a per-domain one
would not be.

A growing gap between `crawler_events_published_total` and
`crawler_events_dispatched_total` is a backlog: subscribers are falling behind
the crawl. It is only possible under `CRAWLER_EVENTS_ASYNC=true`, and it is what
the queue exists to absorb — until `crawler_events_dropped_total` starts
rising, at which point the stream has holes. See the
[event backlog runbook](Runbooks.md#event-dispatch-backlog).

`crawler_event_subscriber_failures_total` climbing in step with the stream is a
subscriber broken outright. The traceback was logged at its first failure.

`crawler_frontier_storage_bytes` growing without bound while
`crawler_frontier_depth` stays flat means URLs are being journalled and never
dispatched — check the politeness gate before suspecting storage.

**Work queued**

| Metric | Kind | Meaning |
|---|---|---|
| `crawler_frontier_depth` | gauge | URLs queued on this node |
| `crawler_frontier_capacity` | gauge | Where it starts refusing |
| `crawler_frontier_oldest_entry_seconds` | gauge | Queue latency — the operational signal |
| `crawler_frontier_depth_by_priority` | gauge | Depth per priority, labelled |

**Politeness**

| Metric | Kind | Meaning |
|---|---|---|
| `crawler_active_domains` | gauge | Domains with live politeness state |
| `crawler_blocked_domains` | gauge | Domains currently denied dispatch |
| `crawler_retry_after_domains` | gauge | Domains held by an explicit `Retry-After` |
| `crawler_dispatches_total` | counter | URLs released for fetching |

**Adaptive rate**

| Metric | Kind | Meaning |
|---|---|---|
| `crawler_adaptive_domains` | gauge | Domains with a learned rate |
| `crawler_adaptive_mean_rate` | gauge | Mean permitted rate |
| `crawler_adaptive_min_rate` / `_max_rate` | gauge | The spread |
| `crawler_adaptive_domains_backing_off` | gauge | Domains whose last response was congestion |
| `crawler_adaptive_domains_at_minimum` | gauge | Domains pinned at the floor |
| `crawler_adaptive_rate_increases_total` / `_decreases_total` | counter | Adjustments made |

**Cluster**

| Metric | Kind | Meaning |
|---|---|---|
| `crawler_ring_size` | gauge | Nodes on this node's ring |
| `crawler_cluster_observed_nodes` | gauge | Nodes with an unexpired heartbeat |
| `crawler_cluster_healthy_nodes` | gauge | Nodes concluded healthy |
| `crawler_cluster_suspected_nodes` | gauge | Absent from enough observations to report |
| `crawler_cluster_unavailable_nodes` | gauge | Nodes the cluster has stopped waiting for |
| `crawler_heartbeat_age_seconds` | gauge | Age of the least recent heartbeat |
| `crawler_cluster_membership_generation` | counter | Distinct membership views held |
| `crawler_cluster_ring_generation` | counter | Times the ring has been rebuilt |

**Forwarding** (present once the node has forwarded something)

| Metric | Kind | Meaning |
|---|---|---|
| `crawler_forwarded_urls_total` | counter | URLs handed to their owner |
| `crawler_forwarded_duplicates_total` | counter | The destination already held it |
| `crawler_accepted_urls_total` | counter | URLs admitted from peers |
| `crawler_accepted_duplicates_total` | counter | Redeliveries recognised |

**Deduplication**

| Metric | Kind | Meaning |
|---|---|---|
| `crawler_bloom_fill_ratio` | gauge | Fraction of bits set |
| `crawler_bloom_estimated_urls` | gauge | URLs the bit pattern implies |
| `crawler_bloom_false_positive_rate` | gauge | Current error rate |
| `crawler_bloom_capacity_urls` | gauge | What it was sized for |

**The scrape itself**

| Metric | Kind | Meaning |
|---|---|---|
| `crawler_metrics_collection_seconds` | gauge | How long collection took |
| `crawler_metrics_sources_failed` | gauge | Sources that could not be read |

A non-zero `crawler_metrics_sources_failed` is worth an alert of its own: it
means some *other* metric is missing rather than zero, and a missing gauge
that a dashboard renders as a flat line is how an outage gets overlooked.

Each source is bounded at **2 seconds**. That matters more than it sounds:
the store-backed sources retry with backoff, which is right on the crawl path
and wrong for a scrape — against an unreachable Redis the full retry budget
runs to about twelve seconds, long enough that the scraper gives up and
retries, piling connections onto a store already in trouble. A bounded source
becomes one recorded error and a report that still arrives. The same bound
applies to the store-backed health checks, for the same reason: a check that
outlives the liveness probe's deadline gets the process killed rather than
reported.

### Why there is no requests-per-second gauge

Rates are exposed as counters — `crawler_dispatches_total`,
`crawler_forwarded_urls_total` — and differentiated by the scraper. Exposing
a pre-averaged rate would mean this crawler choosing a window, and every
dashboard would be stuck with the choice. `rate(crawler_dispatches_total[5m])`
is the query.

## Alerting

Start with these. Thresholds are a starting point, not a recommendation —
tune them against a week of your own data.

```promql
# A node has been evicted. Its domains have moved.
crawler_cluster_unavailable_nodes > 0

# The seen-URL filter is discarding real URLs as duplicates.
crawler_bloom_false_positive_rate > 0.001

# Nodes disagree about how large the cluster is, for more than one cycle.
max(crawler_ring_size) - min(crawler_ring_size) > 0

# Queue latency climbing without bound.
crawler_frontier_oldest_entry_seconds > 3600

# Sites refusing everything, at the rate floor.
crawler_adaptive_domains_at_minimum > 0

# Some metric source is unreadable, so some gauge is missing rather than zero.
crawler_metrics_sources_failed > 0

# The node is up and some source is timing out rather than answering.
crawler_metrics_collection_seconds > 3
```

The ring-size disagreement rule is the one worth having even though it fires
rarely: nodes converge within one observation interval under normal
operation, so a *sustained* disagreement means a partition rather than a
scale event.

## Logs

Structured JSON, one object per line, to stderr. `CRAWLER_LOG_FORMAT=text`
gives human-readable output for a terminal.

Every consequential record carries an `event` field naming the domain event
it corresponds to, so a log can be filtered by fact rather than by message
text:

```sh
# Everything that changed a rate
... | jq 'select(.event == "RateDecreased" or .event == "RateIncreased")'

# Every cluster verdict
... | jq 'select(.event | startswith("Node"))'
```

Levels mean something specific here:

- **INFO** — a thing happened that an operator might want to reconstruct
  later. A node appearing, a ring rebuild, a heartbeat published.
- **WARNING** — a thing happened that an operator should probably look at.
  A node suspected or concluded unavailable, a rate decreased, a rebuild
  declined.
- **ERROR** — a bug, or a failure the code did not anticipate.

A node being *suspected* logs at WARNING and not ERROR, because a rolling
deploy produces it on a cluster that is working perfectly. See
[FailureRecovery.md](FailureRecovery.md).

## Routine operations

### Restarting a node

```sh
kill -TERM <pid>          # or the orchestrator's ordinary stop
```

The stop sequence quiesces the loops, closes the inbound endpoint, waits for
in-flight work, withdraws the heartbeat, and releases the pools — in that
order, because each phase needs what the later ones release. The final log
line reports how long it took and how many queued URLs were discarded.

Queued URLs do not survive a restart. They are not lost to the crawl — they
are rediscovered by whichever node owns them — but the work of finding them
is. The number is reported so a restart that dropped a hundred thousand is
distinguishable from one that dropped none.

### Rolling a whole cluster

One node at a time, waiting for `/ready` before moving on. With the default
thresholds each node is suspected but never concluded unavailable, so no ring
rebuild happens and no domain moves.

Rolling faster than the unavailability threshold will evict nodes and
reshuffle domains. It is safe — the ring converges again — but it moves work
that did not need moving. Check the interval:

```
eviction ≈ max(unavailable_threshold × monitor_interval, liveness_timeout)
        ≈ max(4 × 10s, 15s) = 40s          with the defaults
```

`crawler validate` reports this figure directly, and warns when the two
halves disagree about which one governs.

### Changing configuration

Everything is read at startup and nothing is re-read. Change the environment
and restart the node. For settings that must match across nodes — the ring's
virtual-node count and both Bloom sizing values — change them everywhere
before restarting anything, and see the
[high Bloom occupancy runbook](Runbooks.md#high-bloom-occupancy) for what a
Bloom change actually costs.

### Turning adaptation off

`CRAWLER_RATE_ADAPTIVE=false` reverts every domain to a single fixed rate.
Worth doing if a site has agreed a specific rate with you, and worth
remembering it applies to *every* domain, not just that one.

### Robots enforcement

Five settings, all optional, and the defaults are the ones to run with.

| Variable | Default | What it decides |
|---|---|---|
| `CRAWLER_ROBOTS_ENABLED` | `true` | Whether `robots.txt` is obeyed at all |
| `CRAWLER_ROBOTS_TTL_SECONDS` | `3600` | How long retrieved rules are used |
| `CRAWLER_ROBOTS_CACHE_SIZE` | `4096` | Origins held at once, LRU past it |
| `CRAWLER_ROBOTS_MAX_BYTES` | `524288` | How much of a `robots.txt` is read |
| `CRAWLER_ROBOTS_ON_UNREACHABLE` | `deny` | What a `5xx` or unanswered request means |
| `CRAWLER_CANONICAL_ENABLED` | `true` | Whether `<link rel="canonical">` claims are acted on |
| `CRAWLER_HTTP_ALLOW_PRIVATE_ADDRESSES` | `false` | Whether non-public addresses may be connected to. A security boundary — see [Deployment](Deployment.md#network-egress) |

The TTL does two jobs, and the second is the one to size for. It caps how
often a host is asked for its rules — and, because an unreachable result is
cached too, how long a `5xx` withholds that host. An hour of caching saves a
busy site thousands of requests; an hour of denial after a transient outage is
a long time to stop crawling it. Lower it if the hosts you crawl are flaky.

`crawler validate` warns when enforcement is off, when `on_unreachable` is
`allow`, and when the TTL is under a minute.

Which group in a `robots.txt` addresses this crawler comes from
`CRAWLER_USER_AGENT`: the product name before the `/`, lower-cased, matched
exactly. `DistributedCrawler/1.0` answers to `User-agent: DistributedCrawler`
and falls back to `User-agent: *`. Matching is deliberately not a substring
search — `badcrawler` must not capture rules written for `crawler`.

### Event dispatch

Six settings, all optional, and the defaults are the ones to run with.

| Variable | Default | What it decides |
|---|---|---|
| `CRAWLER_EVENTS_ENABLED` | `true` | Whether events are dispatched at all |
| `CRAWLER_EVENTS_ASYNC` | `false` | Whether delivery is deferred to a background task |
| `CRAWLER_EVENTS_QUEUE_CAPACITY` | `4096` | Events held before the queue drops. Ignored inline |
| `CRAWLER_EVENTS_METRICS` | `true` | The per-event-type counters |
| `CRAWLER_EVENTS_LOGGING` | `true` | The uniform event stream, at DEBUG |
| `CRAWLER_EVENTS_DIAGNOSTICS` | `true` | The flight recorder |

Off means *absent*, not idle: the services are handed no publisher and no
dispatch machinery is built. Events remain fully present as log records, so
nothing is lost but the subscriber-fed surfaces.

**Inline versus async.** Inline is the default because every built-in
subscriber is an in-process counter costing microseconds, and inline buys a
useful guarantee — when a publish returns, every subscriber has seen the event.
Switch to async when a subscriber you added does real work, and accept that
delivery then happens *after* the fact it describes and that a full queue
drops events.

**Seeing the event stream.** The logging subscriber writes at DEBUG under its
own logger name, so it is silent in an ordinary deployment and does not double
the services' own INFO records. To read it, raise that logger specifically
rather than the whole application:

```sh
CRAWLER_LOG_LEVEL=DEBUG   # everything, which is a lot
```

`crawler validate` warns on exactly one combination: dispatch enabled with
every subscriber disabled, which is machinery running for an audience of zero.

### Retrying failed fetches

Seven settings, all optional, and the defaults are the ones to run with.

| Variable | Default | What it decides |
|---|---|---|
| `CRAWLER_RETRY_ENABLED` | `true` | Whether failed fetches are retried at all |
| `CRAWLER_RETRY_MAX_ATTEMPTS` | `3` | Total attempts per URL, the first included |
| `CRAWLER_RETRY_BASE_DELAY_SECONDS` | `1.0` | Backoff before the first retry |
| `CRAWLER_RETRY_MULTIPLIER` | `2.0` | Factor the backoff grows by per attempt |
| `CRAWLER_RETRY_MAX_DELAY_SECONDS` | `60.0` | Ceiling on the backoff, before jitter |
| `CRAWLER_RETRY_JITTER` | `true` | Whether the backoff is spread rather than exact |
| `CRAWLER_RETRY_STATUS_CODES` | `408,425,429,500,502,503,504` | Statuses treated as transient |

Off means *absent*, not idle: the crawl service is handed no policy and no
retry machinery is built. A failed fetch is reported and the URL is not
requeued, which is the behaviour that shipped before this milestone — and a
`503` is handed to the parser like any other response, rather than
short-circuiting.

**What retrying costs at the default budget.** A permanently unreachable host
costs 3 requests and 2.5 s of backoff before the crawler gives up on the URL.
Raising `MAX_ATTEMPTS` to 10 costs 10 requests and 171 s. Both are finite,
which is the property that matters; the tuning question is only how much you
want to spend proving a host is down.

**Jitter matters more than it looks.** Two nodes that failed against the same
host at the same instant would otherwise return to it at the same instant,
having politely waited in lockstep. The spread is applied to the upper half of
the delay only, so a jittered backoff lands in `[d/2, d]` and can never
collapse into an immediate retry.

**The backoff holds the whole domain,** not only the failed URL — the same
call `Retry-After` already makes. A host that just timed out is evidence about
the host. If a domain seems to stall after a single failure, that is this, and
it clears on its own.

`crawler validate` warns on one combination: retrying enabled with
`MAX_ATTEMPTS=1`, which is machinery that can never do anything.

## Capacity

The crawler is cheap in everything except the frontier and the Bloom filter.

| Resource | Cost |
|---|---|
| Ownership lookup | ~2 µs, local, no I/O |
| Frontier entry | ~100 bytes, in memory, bounded by `CRAWLER_FRONTIER_MAX_SIZE` |
| Politeness state | one float per domain contacted, never expired |
| Adaptive rate state | ~200 bytes per domain, created on first response |
| Bloom filter | 9.6 bits per URL, in Redis, allocated up front |

Politeness and adaptive state are per-domain and are not evicted. A crawl
touching ten million distinct domains would hold ten million small records
per node; a crawl touching ten thousand holds ten thousand. If that becomes a
problem it is a real limitation rather than a tuning question — nothing here
expires — and is worth knowing before it does.
