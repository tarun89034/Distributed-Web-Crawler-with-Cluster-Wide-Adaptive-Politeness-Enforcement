# Runbooks

One page per fault. Each says what you will see, what it actually means, how
to confirm it, and what to do — including, where it applies, *nothing*.

That last part is not filler. Several of these are the crawler working
correctly, and the most expensive mistake available is to intervene in a
system that is already handling the problem.

| Fault | Page |
|---|---|
| A node is unavailable | [below](#node-unavailable) |
| Crawling has become slow | [below](#high-latency) |
| The URL filter is filling up | [below](#high-bloom-occupancy) |
| Redis is unreachable | [below](#redis-unavailable) |
| Forwarding keeps failing | [below](#repeated-forwarding-failures) |
| A site is returning 429s | [below](#429-storms) |
| The frontier journal is failing | [below](#frontier-journal-failing) |
| A host is being denied entirely | [below](#robots-denials) |
| Events are being dropped | [below](#event-dispatch-backlog) |
| Retries are not recovering anything | [below](#retries-not-recovering) |

---

## Node unavailable

### What you see

```
crawler_cluster_unavailable_nodes > 0
```

```json
{"level":"WARNING","event":"NodeUnavailable","node_id":"node-c",
 "missed_observations":4,"interpretation":"not observed by this node for the
 configured run of observations; the node may be healthy and unreachable"}
```

`/health` reports `degraded` with a `cluster-view` check naming the node.

### What it means

This node has not seen `node-c` for four consecutive observations *and* at
least the liveness timeout has passed, so it has stopped waiting and rebuilt
its ring without it. About `1/N` of domains moved onto the survivors.

**It does not mean `node-c` is dead.** The event says so explicitly, and the
distinction is load-bearing: a partition looks exactly like a failure from
one side of it. `node-c` may be running perfectly and unable to reach Redis,
or reachable from every node except this one.

### Confirm

```sh
# Ask the node itself. If this answers, it is not dead.
curl node-c:9100/health

# Ask every node what it sees. Disagreement means a partition.
for n in node-a node-b node-c; do
  echo -n "$n: "; curl -s $n:9100/metrics | grep '^crawler_ring_size'
done
```

Three outcomes:

| What you find | What it is |
|---|---|
| `node-c` does not answer at all | A real failure |
| `node-c` answers, others cannot see it | A partition, or `node-c` cannot reach Redis |
| Only *one* node reports it unavailable | That node's view is wrong, not the cluster's |

### Do

**If it is a real failure** — nothing urgent. The cluster has already
rebalanced. Restart `node-c` when convenient; it rejoins on its next
heartbeat and takes its domains back automatically. No hand-off, no state
transfer, no command to run.

**If `node-c` is alive but cannot reach Redis** — see
[Redis unavailable](#redis-unavailable). `node-c` is still crawling what it
holds, and the rest of the cluster has taken over its domains, so the same
domains are briefly owned by two nodes. That resolves the moment `node-c`
sees Redis again.

**If only one node reports it** — that node's observation is failing while
its peers' succeed. Check `crawler_metrics_sources_failed` and the Redis
connectivity check on that node.

**If nodes are flapping in and out** — the thresholds are too tight for your
network. Raise `CRAWLER_FAILURE_UNAVAILABLE_THRESHOLD`, or
`CRAWLER_HEARTBEAT_MONITOR_INTERVAL_SECONDS`, and run `crawler validate` to
confirm the two agree about which one governs.

### Do not

Do not manually edit `ring:nodes` in Redis. Membership is re-asserted by the
nodes themselves on every observation, so an edit is overwritten within one
interval — and during that interval the cluster has two authorities on one
question.

---

## High latency

### What you see

```
crawler_frontier_oldest_entry_seconds     rising without limit
crawler_frontier_depth                    at or near capacity
crawler_blocked_domains                   high relative to active_domains
```

`/health` reports `degraded` with a `frontier-pressure` check.

### What it means

URLs are arriving faster than politeness lets them out. That is the token
bucket doing its job — it is *supposed* to hold work back — so the question
is not why work is queued but whether the queue is draining at all.

### Confirm

```sh
curl -s localhost:9100/metrics | grep -E \
  'frontier_depth|blocked_domains|active_domains|adaptive_(mean|min)_rate'
```

| Pattern | Cause |
|---|---|
| `blocked_domains` ≈ `active_domains` | Every domain is rate-limited. The rates are low, or the work is concentrated on a few domains. |
| `adaptive_mean_rate` near the floor | Sites are refusing. See [429 storms](#429-storms). |
| `frontier_depth` at capacity, few blocked | Discovery is outrunning fetching. |
| `retry_after_domains` high | Sites have explicitly asked to be left alone. Nothing to fix. |

The concentration case is the common one and is not a bug: a crawl of ten
thousand URLs on one domain is bounded by that domain's rate however much
capacity the cluster has. Check whether the queue is one domain deep:

```sh
crawler status | grep -A3 frontier_depth_by_priority
```

### Do

**If sites are refusing** — [429 storms](#429-storms). Do not raise the rate
limits to drain the queue faster; that is the fault, not the fix.

**If discovery is outrunning fetching** — the frontier is full and refusing
forwarded work with `503`. Peers retry, so nothing is lost, but the cluster
is at capacity. Add nodes, or raise `CRAWLER_FRONTIER_MAX_SIZE` if there is
memory for it (~100 bytes per entry).

**If one domain dominates** — nothing to do at this layer. That domain's
rate is the ceiling, and the round-robin already ensures other domains are
not starved behind it.

### Do not

Do not raise `CRAWLER_RATE_MAX_RPS` to clear a backlog. The adaptive
controller is already at whatever rate sites tolerate; raising the ceiling
lets it probe higher, get refused, and back off again — more requests, no
more throughput, and a worse relationship with the sites being crawled.

---

## High Bloom occupancy

### What you see

```
crawler_bloom_false_positive_rate > CRAWLER_BLOOM_FALSE_POSITIVE_RATE
crawler_bloom_fill_ratio          climbing past ~0.5
```

```json
{"level":"WARNING","message":"bloom filter is over its designed capacity"}
```

### What it means

**This is the quietest serious fault in the system.** The filter is not
failing; it is reporting URLs it has never seen as already seen, so the
crawler is discarding real work and reporting nothing. Coverage falls and
every other metric looks fine.

A Bloom filter cannot be wrong in the other direction — it never reports a
seen URL as new — so the damage is always missed pages, never duplicates.

### Confirm

```sh
curl -s localhost:9100/metrics | grep bloom
```

Compare `crawler_bloom_estimated_urls` against
`crawler_bloom_capacity_urls`. The filter is sized for the capacity; the
estimate is what the bit pattern implies has actually been recorded.

### Do

The filter is **fixed-size and cannot be grown in place**. Growing it means
either rebuilding it, which cannot be done atomically against a live cluster,
or chaining filters, which turns one round trip into one per generation.
Neither is built. So the options are:

**Start a new filter.** Change `CRAWLER_BLOOM_KEY` to a new name, raise
`CRAWLER_BLOOM_EXPECTED_ITEMS`, and restart every node with both settings.
The crawl re-discovers URLs it has already fetched — that is the cost — but
coverage recovers immediately and nothing is corrupted.

**Accept the error rate.** If the crawl is nearly finished, a rising
false-positive rate may cost less than a restart. Read
`crawler_bloom_false_positive_rate` as the fraction of new URLs being
discarded, and decide.

Both sizing settings must be changed on **every node simultaneously**. They
determine which bits a URL occupies, so nodes configured differently write
two incompatible layouts into one array — which is worse than the problem
being fixed.

### Prevent

Size for the crawl you intend, not the one you have started. The filter is
allocated up front, and 9.6 bits per URL means even a generous estimate is
cheap: a billion URLs is 1.2 GiB. `crawler validate` warns when the frontier
capacity exceeds the filter's sizing.

---

## Redis unavailable

### What you see

```
crawler_metrics_sources_failed > 0
```

`/health` reports `unhealthy` (503) with a failing `coordination-store`
check. `/ready` reports not ready, pending `repositories`.

```json
{"level":"WARNING","message":"scheduled task failed; retrying at the next interval"}
```

### What it means

The node has lost cluster coordination. It **has not stopped working**:

| Still works | Does not work |
|---|---|
| Crawling domains it already owns | Seeing peers, or being seen |
| Computing ownership (the ring is in memory) | Learning about membership changes |
| Accepting forwarded envelopes | Deduplicating against the cluster |
| Forwarding to peers | Recording new URLs as seen |
| Answering `/health` and `/metrics` | Publishing heartbeats |

That asymmetry is deliberate: ownership is computed rather than looked up
precisely so a coordination outage does not stop a crawl.

### Confirm

```sh
redis-cli -h $CRAWLER_REDIS_HOST ping
crawler validate                 # the redis-connectivity check names the error
```

### Do

**Fix Redis.** Nothing in the crawler needs to be told when it comes back —
the background loops retry every interval, and the first successful
observation restores everything. The chaos suite covers exactly this
(`test_the_cluster_resumes_when_the_store_returns`).

**Do not restart the nodes.** They are degraded, not broken, and a restart
discards their frontiers for no benefit. This is why `/health` answers `200`
for degraded: a liveness probe that failed here would restart the entire
cluster during a Redis outage.

**Expect double-crawling briefly.** With every node blind, each keeps its
last known ring, so ownership stays stable — but new URLs cannot be
deduplicated, so a URL discovered by two nodes is crawled by both. That
resolves when Redis returns.

**If Redis came back empty** — a restart with no persistence — the nodes
repopulate membership themselves on their next heartbeat. The *seen-URL
filter* does not repopulate: it starts empty and the crawl re-discovers
pages it has already fetched. Nothing is corrupted.

---

## Repeated forwarding failures

### What you see

```json
{"level":"WARNING","event":"EnvelopeRejected","status":409,
 "reason":"envelope is addressed to node 'node-b', not 'node-c'"}
```

or a rising gap between `crawler_forwarded_urls_total` on senders and
`crawler_accepted_urls_total` on receivers.

### What it means

Depends entirely on the status, and the statuses were chosen so the sender's
retry policy does the right thing without parsing a message:

| Status | Meaning | Retried |
|---|---|---|
| `202` | Queued, or already queued | Done |
| `400` | Not a valid envelope | No — permanent |
| `409` | Addressed to a different node | No — permanent |
| `413` | Over the body cap | No — permanent |
| `503` | Frontier full | **Yes**, with backoff |

### Confirm

```sh
# Which peers does this node think exist, and where?
crawler validate --show-config | grep forwarding.peers

# Is the destination listening?
curl -s node-b:9100/ready
```

### Do

**`409` — misdirected.** A peer list points a node identity at the wrong
address. The receiver checks only that the envelope names *it*; it never
recomputes ownership, deliberately, so this is always a configuration error
and never a disagreement about who owns what. Fix the peer list on the
sender.

**`503` — the destination's frontier is full.** Not an error. Backpressure
is working: the envelope waits in the sender's memory and is delivered when
there is room. If it persists, the destination is at capacity — see
[high latency](#high-latency).

**Connection refused or timeouts** — the peer is down or unreachable. Check
whether the cluster also considers it unavailable
([node unavailable](#node-unavailable)). If the peer is up and reachable but
forwarding fails, check that `CRAWLER_FORWARDING_LISTEN_HOST` is not
loopback: a node bound to `127.0.0.1` is invisible to peers.

**"no address configured"** — a permanent failure, deliberately, rather than
three backed-off attempts. It is a deployment gap: the destination is not in
this node's peer list. Add it.

### Do not

Do not add retries for `400`, `409`, or `413`. Repeating those requests
cannot produce a different answer and consumes the receiver's capacity while
delaying the error.

---

## 429 storms

### What you see

```
crawler_adaptive_domains_backing_off      high
crawler_adaptive_domains_at_minimum       non-zero
crawler_adaptive_rate_decreases_total     climbing fast
crawler_retry_after_domains               non-zero
```

```json
{"level":"WARNING","event":"RateDecreased","domain":"example.com",
 "outcome":"throttled","previous_rate":1.6,"requests_per_second":0.8,
 "at_minimum":false}
```

### What it means

A site is refusing requests and the crawler is backing off. **This is the
system working.** Every decrease is the crawler being told it was going too
fast and halving immediately; the log is loud because a site being unhappy is
worth knowing about, not because anything has failed.

The figure that changes this from "working" to "worth acting on" is
`crawler_adaptive_domains_at_minimum`. A domain pinned at the floor is one
the crawler has backed off from as far as it is permitted to, and the site is
*still* refusing. No amount of further backing off will help.

### Confirm

```sh
crawler status | grep -E 'adaptive_(domains|min_rate|mean_rate)'
```

Then find which sites, from the logs:

```sh
... | jq -r 'select(.event == "RateDecreased" and .at_minimum) | .domain' | sort | uniq -c
```

### Do

**A few domains backing off, none at the minimum** — nothing. This is
ordinary. The rate will find its level and climb back when the site recovers.

**Domains pinned at the minimum** — the crawler is at its floor and being
refused anyway. Either:

- The site is blocking by user agent or IP rather than by rate, in which case
  the rate is irrelevant and no setting will fix it. Check what the responses
  actually say.
- `CRAWLER_RATE_MIN_RPS` is above what the site will tolerate. Lower it. The
  floor exists so a site that refuses everything cannot be throttled out of
  the crawl silently, not because the value is right for every site.

**Every domain backing off at once** — that is not the sites. Check for an
egress proxy, a shared NAT, or a network fault returning `503`s that look
like the origin's. `crawler_adaptive_domains_backing_off` approaching
`crawler_adaptive_domains` is the signature.

**A site sending `Retry-After`** — already handled, twice over. The deadline
is honoured outright and the rate is cut as well, because waiting exactly as
long as asked and then resuming at the rate that provoked the request is how
a crawler gets itself blocked while believing it is being polite.

### Do not

Do not raise `CRAWLER_RATE_MIN_RPS` or `CRAWLER_RATE_MAX_RPS` to crawl a
refusing site faster. The controller is already at the site's limit; raising
the bounds produces more refused requests, not more pages, and risks the
crawler being blocked outright.

Do not set `CRAWLER_RATE_ADAPTIVE=false` to "stop the noise". That fixes the
log lines by removing the mechanism that was protecting the site.

---

## Frontier journal failing

### What you see

`/health` reports `frontier-durability` as **failed**, and the log carries
`could not journal a dispatch; a crash may re-queue this URL` or a
`PersistenceError` naming the journal path.

The node is still crawling. That is not a contradiction — see below.

### What it means

Queued work is no longer reaching disk. The crawl itself is unaffected,
because the in-memory queue is the one that decides what to dispatch and the
journal only records it. What has been lost is the *guarantee*: if this node
restarts now, it starts with an empty frontier.

Ordinary causes, in rough order of likelihood:

- **The disk is full.** By far the most common, and the log will usually say
  so. The journal is small — ~240 bytes per queued URL — so a full disk is
  rarely the crawler's own doing.
- **The volume was unmounted or remounted read-only.** Common in containers
  when a node is rescheduled onto a host where the claim did not follow.
- **Permissions changed** on the journal path or its directory.
- **Two nodes are sharing one journal file.** This is the serious one: SQLite
  will lock against itself, and beyond the errors the nodes will recover each
  other's URLs and crawl domains they do not own.

### Confirm

```sh
crawler status                    # frontier-durability, with the path
df -h /var/lib/crawler            # is the volume full?
ls -l  /var/lib/crawler/*.db*     # does the file exist, and is it writable?
sqlite3 /var/lib/crawler/frontier.db 'select count(*) from pending;'
```

Check the path against every other node's `CRAWLER_FRONTIER_PATH`. If two
nodes report the same path *and* the same volume, stop reading and fix that
first.

### Do

**Free the disk, or fix the mount.** The journal resumes on the next write
with no restart and no intervention — there is no repair step, because every
write is independent.

**Then decide about restarting.** Restarting while the journal is broken
cashes in exactly the loss the alarm is warning about: the queue is gone the
moment the process exits. If the frontier is deep, fix the storage *first* and
let it drain or re-journal before any planned restart.

**If the file itself is corrupt** — `sqlite3` refuses to open it, or the node
refuses to start reporting a row it cannot read — delete it. The queue is
lost, and the crawl is not: those URLs are rediscovered by whichever node owns
them. A journal you cannot read is worth less than a clean empty one.

### Do not

Do not set `CRAWLER_FRONTIER_DURABLE=false` to clear the alarm. That silences
the check by removing the thing it was checking, and the next restart loses
the queue quietly instead of loudly.

Do not point two nodes at one file to "share the work". Work is divided by the
hash ring, and a shared frontier gives two nodes each other's URLs — which is
the one way to break derived ownership without touching the ring.

---

## Robots denials

### What you see

`crawler_robots_denied_total` climbing, `crawler_pages_fetched_total` flat for
a host you expect to be crawling, and — in the case that actually needs you —
`crawler_robots_fetch_failures_total` rising alongside them.

`/health` reports the `robots` check as `warned`:

```
robots: 4,812 robots.txt retrieval(s) failed and this node denies on
unreachable, so whole hosts are being withheld
```

Logs carry one `RobotsDenied` record per refused URL and one
`robots.txt is unavailable` warning per failed retrieval.

### What it means

There are two situations here and they need opposite responses.

**Denials without retrieval failures are the crawler working.** A site
published rules, the crawler read them, and it is obeying them. A high denial
count means a restrictive site, not a broken node — and `robots_denied` is
deliberately not counted as a failure anywhere, for exactly this reason.
Nothing to do.

**Denials caused by retrieval failures are a real problem.** Under the default
`CRAWLER_ROBOTS_ON_UNREACHABLE=deny`, a host whose `robots.txt` answers `5xx`
or cannot be reached has its *entire* domain withheld until the cache entry
expires — up to `CRAWLER_ROBOTS_TTL_SECONDS`, an hour by default. One
transient outage can therefore stop a host being crawled long after the outage
is over.

A `404` is not this. A host that answers `404` has successfully said it
publishes no rules, and nothing is restricted.

### Confirm

Separate the two cases first:

```promql
rate(crawler_robots_fetch_failures_total[15m])
```

Zero means the denials are genuine rules and there is nothing to fix.

Then check the file yourself, as the crawler sees it:

```sh
curl -sS -o /dev/null -w '%{http_code}\n' https://example.com/robots.txt
```

And confirm which group applies — the product name before the `/` in
`CRAWLER_USER_AGENT`, lower-cased:

```sh
curl -sS https://example.com/robots.txt
```

A group naming your crawler overrides `User-agent: *` entirely, including for
paths it does not mention.

### Do

**If retrievals are failing:** fix the reachability. Outbound egress rules, DNS,
and a proxy that intercepts `/robots.txt` are the usual three. The crawler
retries on its own once the cache entry expires; there is no repair step.

**If you need it back sooner,** lower `CRAWLER_ROBOTS_TTL_SECONDS` and restart.
That shortens both the caching *and* the denial window, which is the trade the
setting exists to let you make.

**If the hosts are yours** — an internal crawl, a staging environment, a
service whose `robots.txt` genuinely does not exist — set
`CRAWLER_ROBOTS_ON_UNREACHABLE=allow`. `crawler validate` will warn about it
every startup, which is correct: it is the right answer for infrastructure you
operate and the wrong one for strangers.

**If the denials are genuine rules,** do nothing. That is the system working.

### Do not

Do not set `CRAWLER_ROBOTS_ENABLED=false` to raise the crawl rate. That does
not fix a retrieval problem; it fetches URLs that hosts have explicitly asked
crawlers not to, which is the behaviour this project exists not to have. If a
site's rules are genuinely too restrictive for a crawl you are entitled to run,
the answer is a group addressed to your user agent in their `robots.txt`, not
a switch on your side.

Do not raise `CRAWLER_ROBOTS_TTL_SECONDS` to reduce retrieval failures. It
reduces the *number* of failures by asking less often, and lengthens how long
each one withholds a host.

---

## Event dispatch backlog

### What you see

```
crawler_events_dropped_total            > 0
crawler_event_queue_depth               climbing, or pinned at capacity
crawler_event_subscriber_failures_total climbing in step with the stream
```

`/health` reports the `event-dispatch` check as `warned`:

```
event-dispatch: 12,481 event(s) dropped at a full queue — 2,104,900 published,
2,092,419 dispatched (queued), 3 subscriber(s)
```

A subscriber that raised logged a full traceback at its **first** failure, at
ERROR. Later failures from the same subscriber are at DEBUG, so the traceback
you want is the earliest one.

### What it means

Two distinct faults share this page, and the metrics tell them apart.

**Drops mean subscribers cannot keep up with the crawl.** The dispatch queue
filled and started discarding the newest events. That is the queue working as
designed — an observability queue must never apply backpressure to the crawl
it observes, so it drops rather than slowing the crawler down — but it means
the event stream now has holes, and anything reading it is working from an
incomplete picture. **The crawl itself is unaffected.** Pages are still being
fetched at the same rate; only the reporting is lossy.

Drops are only possible under `CRAWLER_EVENTS_ASYNC=true`. An inline
dispatcher has no queue to overflow, and `crawler_events_dropped_total` is
flat at zero on one.

**Subscriber failures mean an observer is broken.** The dispatcher caught the
exception, counted it, and carried on to the other subscribers and the next
event. Nothing about the crawl changed. What changed is that one subscriber's
view of the stream now has gaps — and a failure count climbing one-for-one
with `crawler_events_dispatched_total` is a subscriber broken outright rather
than one that tripped over a single odd event.

### Confirm

Separate the two:

```sh
curl -s localhost:9100/metrics | grep -E \
  'events_(published|dispatched|dropped)_total|event_queue_depth'
```

Then find which subscriber is slow, or which is failing:

```sh
curl -s localhost:9100/metrics | grep event_subscriber_
```

`crawler_event_subscriber_seconds_total` divided by that subscriber's
`handled` count is its mean cost per event. Compare the three: the built-in
subscribers are microseconds, so anything in milliseconds is the one to look
at.

### Do

**If a subscriber is failing** — read the traceback logged at its first
failure and fix it. There is nothing to restart: the dispatcher has been
containing the failure all along, and a fixed subscriber starts seeing events
again the moment the node runs the corrected code.

**If drops are caused by one slow subscriber** — that is the real fault, and
raising the queue only delays it. A subscriber doing I/O on the delivery path
is the usual cause; it should buffer locally and flush on its own schedule
instead.

**If drops are caused by a genuine burst** — raise
`CRAWLER_EVENTS_QUEUE_CAPACITY` and restart. Each queued event is a reference
and a timestamp, so a deep queue is cheap.

**If the stream does not need to be complete** — accept the drops. They are
counted, so the incompleteness is visible rather than silent, and a sampled
event stream is a legitimate thing to run.

### Do not

Do not set `CRAWLER_EVENTS_ENABLED=false` to clear the alarm. That removes the
reporting rather than fixing it, and the failing subscriber or the slow one is
still whatever it was.

Do not switch to `CRAWLER_EVENTS_ASYNC=false` to stop the drops. Inline
dispatch cannot drop, so the counter does go to zero — by moving the slow
subscriber's cost onto the crawl path, where it slows down page fetching
instead. That trades a visible reporting problem for an invisible throughput
one.

---

## Retries not recovering

### What you see

```
crawler_retries_exhausted_total   climbing steadily
crawler_retry_successes_total     flat, or near it
crawler_retry_attempts_total      climbing with the exhaustions
```

In the log, `retries exhausted; the url was given up` at WARNING, repeatedly,
usually clustered on a handful of domains.

### What it means

The crawler is retrying and getting nothing back for it. Every failure now
costs `CRAWLER_RETRY_MAX_ATTEMPTS` requests instead of one, and each of those
URLs is given up at the end anyway.

This is retrying working exactly as designed against a fault it cannot fix.
The feature exists for the *transient* failure — the reset connection, the
momentary `503` — and the way you tell that apart from a durable outage is
precisely this ratio. Successes near zero means the failures are not
transient.

**Which is not automatically a reason to act.** A crawl reaching a set of
hosts that are genuinely down will look exactly like this and is behaving
correctly; the retries are the cost of finding out, and it is bounded. What
makes it worth investigating is the *scale*: a few domains is the web, and a
large share of the crawl is a fault on this side.

Note that the crawl itself is not stalled. A domain waits out its backoff and
other domains dispatch meanwhile — that is what the fourth brake being
per-domain rather than global buys.

### Confirm

Find out whether it is concentrated or spread:

```sh
grep 'retries exhausted' /var/log/crawler.log | tail -200 \
  | grep -o '"domain": "[^"]*"' | sort | uniq -c | sort -rn | head
```

Then find out whether the failures have a status or none:

```sh
grep 'retries exhausted' /var/log/crawler.log | tail -200 \
  | grep -o '"failure": "[^"]*"' | sort | uniq -c | sort -rn
```

`http-503` concentrated on a few hosts is those hosts. `FetchTimeoutError`
spread across many unrelated hosts is this node's network or DNS, and the
remote sites are fine.

Check whether the rate controller agrees the hosts are unhealthy:

```sh
curl -s localhost:9100/metrics | grep -E 'adaptive_domains_at_minimum|fetch_seconds_mean'
```

### Do

**If it is a handful of hosts that are genuinely down** — nothing. The cost is
bounded at `MAX_ATTEMPTS` requests per URL and the crawl is making progress
elsewhere. Consider whether those hosts belong in the crawl at all.

**If `FetchTimeoutError` is spread across unrelated hosts** — this is a local
network fault, and retrying is amplifying it. Fix the network. Until then,
lowering `CRAWLER_RETRY_MAX_ATTEMPTS` to `1` reduces the amplification while
you investigate.

**If one host is being hit repeatedly and hard** — check
`crawler_adaptive_domains_at_minimum`. Retrying and adaptive rate control are
separate mechanisms and both are responding to the same evidence; if the rate
policy has already taken the host to its floor, retrying past that is spending
requests a host has clearly asked you not to spend. Raising
`CRAWLER_RETRY_BASE_DELAY_SECONDS` costs nothing but patience.

**If the failures are `429`** — read [429 storms](#429-storms) instead. That
is a rate problem wearing a retry problem's clothes, and the fix is there.

### Do not

Do not raise `CRAWLER_RETRY_MAX_ATTEMPTS` because URLs are being given up.
Exhaustion is the *bound* working. Raising it multiplies the requests spent on
hosts that have already declined to answer several times.

Do not set `CRAWLER_RETRY_ENABLED=false` to clear the alarm. That stops the
counting, not the failing, and it also silently changes what a `503` means —
those responses go back to reaching the parser as ordinary pages.

Do not conclude the crawl is stalled from this page alone. Check
`crawler_pages_fetched_total`: a node retrying one bad domain while fetching
thousands of good pages is healthy, and the exhaustion counter says nothing
about the rest of the crawl.

## Cross-host canonical claims

### What you see

`crawler_canonical_rejected_total` climbing, and `CanonicalRejected` records in
the log stream:

```
canonical claim rejected  url=https://some.host/page
                          declared_url=https://elsewhere.example/target
                          reason=cross-host
```

Nothing else changes. Crawl throughput, fetch failures, and the frontier are
all unaffected, because a refused claim is refused before anything is placed.

### What it means

A page declared `<link rel="canonical">` pointing at a URL on a host it does
not serve, and the crawler refused to act on it.

**This is the security boundary working, not a fault.** Honouring such a claim
would let one page record an arbitrary URL as seen in a cluster-wide filter
that cannot delete, barring that URL from the crawl permanently. See
[Architecture.md](Architecture.md#canonical-url-handling) for the threat model.

Two situations produce these, and they need different responses.

**A trickle across many hosts is normal.** Syndicated content, CDN
misconfiguration, and sites that moved domains without updating their tags all
produce honest cross-host canonicals. The crawler refuses them, the pages are
still crawled, and their links are still followed. Nothing is lost except the
canonical form, which will be reached anyway if anything links to it.

**A single host producing them in volume is worth looking at.** Group the
`CanonicalRejected` records by `url` host and by `declared_url` host. One
source host naming many URLs on one target host is either a badly broken
template or a deliberate attempt to bar a competitor's URLs from crawls that
are less careful than this one.

### What to do

Read the events rather than the counter — the counter says something happened
and the events say what was claimed:

```sh
# which hosts are making claims, and about whom
grep '"message": "canonical claim rejected"' crawler.log \
  | jq -r '[.url, .declared_url] | @tsv'
```

If it is honest misconfiguration on a site you care about, there is nothing to
do here: the crawler is already crawling the pages, and the site's own links
will lead to the canonical form.

If it is a host attempting to poison other crawlers, the crawler has already
declined. Consider whether that host is worth crawling at all — but that is a
seed-list decision, not a configuration one.

### Do not

Do not look for a setting that permits cross-host claims. There is not one,
deliberately. `CRAWLER_CANONICAL_ENABLED=false` disables canonical handling
entirely; it does not relax the rule, and no setting does.

Do not treat `crawler_canonical_placed_total` being lower than
`crawler_canonical_honoured_total` as related to this. That gap means honoured
claims named URLs the crawler had already seen, which is the ordinary state of
a site that has been crawled through.
