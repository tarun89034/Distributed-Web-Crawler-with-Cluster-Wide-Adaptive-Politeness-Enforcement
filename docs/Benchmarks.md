# Benchmark Guide

What is measured, how to run it, and how to read the results.

## Running everything

```sh
uv run python scripts/run_benchmarks.py
```

Runs all fifteen benchmarks and writes two files to `build/benchmarks/`:

- `benchmark-report.md` — for a human, and for a pull request
- `benchmark-report.json` — for anything that diffs two runs

Each benchmark runs in its own subprocess, so one that crashes becomes one
row saying so rather than taking the report with it. Exit code is `1` if any
benchmark did not complete.

```sh
# A subset, while working on one subsystem
uv run python scripts/run_benchmarks.py --only bloom,recovery

# Somewhere else
uv run python scripts/run_benchmarks.py --output-dir /tmp/before
```

The typical use is two runs either side of a change:

```sh
git stash && uv run python scripts/run_benchmarks.py --output-dir /tmp/before
git stash pop && uv run python scripts/run_benchmarks.py --output-dir /tmp/after
diff /tmp/before/benchmark-report.md /tmp/after/benchmark-report.md
```

## Running one

Every benchmark is a standalone script with no framework and no dependencies
beyond the crawler itself:

```sh
uv run python scripts/benchmark_bloom.py
uv run python scripts/benchmark_recovery.py
```

Two of them measure more when Redis is reachable, and skip those sections
otherwise:

```sh
CRAWLER_REDIS_HOST=localhost uv run python scripts/benchmark_bloom.py
CRAWLER_REDIS_HOST=localhost uv run python scripts/benchmark_membership.py
CRAWLER_REDIS_HOST=localhost uv run python scripts/benchmark_redis.py
```

## What each one measures

| Benchmark | Question it answers |
|---|---|
| `hashring` | How fast is an ownership lookup, and how evenly is the keyspace divided? |
| `frontier` | What do enqueue, dequeue, ageing, and snapshots cost at depth? |
| `politeness` | What does an eligibility check cost, and does it grow with domains? |
| `redis` | What does each repository operation cost through a real server? |
| `fetcher` | What does connection pooling actually save? |
| `parser` | How many pages and links per second? |
| `forwarding` | What does an envelope cost to encode, decode, and deliver? |
| `bloom` | Does the filter hit its predicted error rate and memory? |
| `membership` | What does observing a 100- and 1,000-node cluster cost? |
| `recovery` | How fast does a ring rebuild, and how much moves? |
| `adaptive_rate` | Does AIMD converge, and does it reduce refusals? |
| `crawl_loop` | What does orchestration cost on top of the work it orchestrates? |
| `durable_frontier` | What does journalling cost per URL, and how fast does a queue recover? |
| `robots` | What does obeying `robots.txt` cost on the dispatch path? |
| `events` | What does publishing a domain event cost, by dispatch strategy? |
| `retry` | What does a retry decision cost, and how bounded is a dead host? |
| `canonical` | What does judging a canonical claim cost, and how much can one page introduce? |

## Reading the results

### These are relative numbers

Figures from different machines are not comparable. Figures from the same
machine across two commits are, and that is what the benchmarks are for. A
report with no earlier report to compare against tells you very little.

### The two shapes to look for

Most of these measure a **per-operation cost** that should be flat in the
size of the thing being measured. A lookup that costs 2 µs at 100 domains and
2 µs at 10,000 is the property being verified; one that has become linear is
the regression worth catching.

The exceptions are honest and expected: observation is linear in cluster
size, because it reads every heartbeat, and a ring rebuild is `O(N·V)`,
because it re-sorts the whole ring.

### The adaptive-rate benchmark is different

It measures *behaviour*, not speed. The interesting numbers are whether the
controller converges on a site's real capacity and how much it reduces
refusals — and the comparison is against a fixed-rate crawler, because
"AIMD converged" means little without "and the alternative did not".

Against a site serving 0.5 rps, adaptation gets 94% of its requests served
where a fixed 1.0 rps crawler gets **none** — every request refused. That
row is the one to check after a change to the controller.

## Current figures

Measured on one machine; treat them as shape rather than as promises.

### The hot path

| Operation | Cost |
|---|---|
| Ownership lookup | ~2 µs |
| Frontier enqueue / dequeue | 2.7 µs / 1.7 µs |
| Politeness eligibility check | 0.7 µs |
| Adaptive rate lookup | 0.12 µs |
| Adaptive rate update | 0.46 µs |
| URL fingerprint | 1.05 µs |
| Robots evaluation, rules held | 5.6 µs (10 rules) / 9.9 µs (100) |
| Event publish, inline, three subscribers | 3.3 µs |
| Event publish, queued (enqueue only) | 0.29 µs |
| Transient-status check (every response) | 0.10 µs |
| Retry decision (failures only) | 0.92 µs |
| Canonical claim, weighted as the web is | 9.1 µs |

Everything a crawler does per URL is microseconds and local. Nothing on this
path touches Redis, which is the property that lets a node keep crawling
through a coordination outage.

### Per-subsystem

| | Result |
|---|---|
| Bloom memory | 9.6 bits/URL — 1.14 MiB per million |
| Bloom false-positive rate | 0.00956 measured against a 0.01 target |
| Envelope encode / decode | 6.9 µs / 10.9 µs, ~299 bytes |
| Forwarding throughput | ~3,600 envelopes/s, flat from 1k to 10k |
| Parsing | ~300 pages/s, ~15,500 links/s |
| Heartbeat publish | 4.9 µs, flat in cluster size |
| Crawl iteration (10-link page, no network) | 240 µs — 24 µs per link |
| Whole crawl, seed to empty frontier | ~1,280 pages/s, ~12,800 links/s, flat from 200 to 2,000 pages |
| Frontier enqueue, journalled (`normal` / `full`) | 86 µs / 479 µs, against 1.6 µs in memory |
| Frontier recovery | ~10 µs per URL — 100,000 queued back in 0.96 s |
| Journal size | ~240 bytes per queued URL |
| `robots.txt` parse | 12 µs at 10 rules, 877 µs at 1,000 — ~880 ns per rule |
| Path match, literal prefixes | 0.81 µs at 10 rules, 5.0 µs at 100 |
| Path match, wildcard patterns | 1.9 µs at 10 rules, 15.1 µs at 100 |
| Robots cache past its bound | 95 µs per evaluation, every one a retrieval and an eviction |
| Event publish, no subscribers | 0.20 µs — the floor the port itself costs |
| Event publish, metrics subscriber only | 0.46 µs |
| Queued dispatch, end to end | ~235,000 events/s through the drain task |
| Publish with a permanently failing subscriber | 1.2 µs — containment is cheaper than delivery |
| Retry decision, permanent failure | 0.80 µs |
| Retry decision, jittered | 1.14 µs |
| Register a retry backoff | 0.79 µs |
| Gate check, backoff outstanding | 0.27 µs — an outstanding deadline returns before the bucket |
| Cost of a permanently dead host | 3 requests / 2.5 s at the default budget; 10 / 171 s at `max_attempts=10` |
| Canonical decision, page names itself | 8.9 µs — the branch almost every page takes |
| Canonical decision, same host | 12.5 µs |
| Canonical decision, cross host | 13.7 µs, log record excluded |
| Canonical rejection, log record included | 54 µs — the write, not the comparison |
| URLs one page can introduce | 50 via links, at most 1 via a canonical, 0 across hosts |
| Observation | 0.10 ms at 100 nodes, 0.90 ms at 1,000 |

### Cluster operations

| | 100 nodes | 1,000 nodes |
|---|---|---|
| Recovery cycle, steady state | 0.54 ms | 5.15 ms |
| Recovery cycle, the eviction | 4.6 ms | 109 ms |
| Ring rebuild (128 virtual nodes) | 1.19 ms | 16.3 ms |
| Domains moved when one node leaves | 0.91% | 0.10% |

A 1,000-node cluster observing itself every ten seconds spends about 0.05% of
one core knowing who is there.

### Adaptive control

| Site capacity | Adaptive served | Fixed-rate (1.0 rps) |
|---|---|---|
| 0.5 rps | 94% | **0%** |
| 6.0 rps | 99% | 1.0 rps of 6 available |

Refusals fall 93–98% against a fixed rate; mean latency falls 87–91%, because
an overloaded server is a slow one.

## Adding a benchmark

Follow the existing pattern rather than reaching for a framework:

1. `scripts/benchmark_<name>.py`, standalone, no dependencies beyond the
   crawler.
2. Log through `crawler.core.logging` to a logger named `benchmark.<name>`.
   The consolidated report finds measurements by that prefix.
3. Quieten the crawler's own loggers to `WARNING` if the code under test logs
   per operation — otherwise the report measures logging.
4. Add `("<name>", "<what it measures>")` to `BENCHMARKS` in
   `scripts/run_benchmarks.py`.

Two things the existing benchmarks do that are worth copying. **Report what a
number includes**: the recovery benchmark's reassignment row is dominated by
resolving 20,000 domains twice, not by the ring work, and says so. **Report
the shape, not one point**: measuring at 100 *and* 1,000 nodes is what turns
"it is fast" into "it is linear", which is the claim that actually holds.

## What benchmarking has caught

Worth recording, because both looked negligible in review and neither was
visible in any functional test:

- Reading ring membership through `ring_snapshot()` materialised every
  virtual node — 128,000 objects for a 1,000-node ring — on a path that runs
  twice per observation.
- `set(current)` written inside a comprehension was rebuilt per element,
  making the *unchanged* case quadratic in cluster size.

Together they were 190 ms of a 195 ms steady-state recovery cycle at 1,000
nodes. Both are now pinned by source guards in the test suite, since neither
is observable in behaviour.

The durable frontier added a third, and this one announced itself: journalled
**dequeue cost more than journalled enqueue** — 200 µs against 87 µs — which
made no sense, since a dispatch and an enqueue are each one transaction. The
cause was the in-flight retention prune running on every take and ordering by
`taken_at`, a column with no index, so every dispatch sorted the whole table.
Ordering by `rowid` instead (already the primary key, and in take order) and
amortising the prune to once per retention window brought dequeue to 166 µs
and cut recovery of a 100,000-URL queue from 1.53 s to 0.96 s.

The general lesson is the one this document opens with: the number worth
looking at is rarely the absolute one. Nothing about 200 µs looks alarming in
isolation. It was only suspicious *next to* the 87 µs of the operation that
does strictly less work.

Event dispatch produced a fourth, and it is the cheapest kind to catch: a
number that was *obviously* wrong the moment it was read next to its
neighbour. Publishing with no subscribers at all costs 0.20 µs; publishing to
the three built-in subscribers costs 3.3 µs. Nearly all of that gap is the
logging subscriber building a log record that is then discarded unemitted at
DEBUG — which is the correct behaviour and still worth knowing, because it
means the default configuration's publish cost is dominated by a subscriber
most deployments never read. Anyone tempted to add a fourth subscriber has the
right yardstick in front of them.

Robots enforcement produced a fifth of a different kind — a design decision
the benchmark justified rather than a defect it exposed. Splitting pattern
matching by shape, so that a literal prefix is a `str.startswith` and never
becomes a regular expression, is worth **2.4× at ten rules and 3× at a
hundred**. That is the difference between 5 µs and 15 µs on a path that runs
once per dispatch, and since nearly every rule published on the web is a
literal prefix, the specialised branch is the one almost every crawl takes.
Without the measurement it would have looked like premature optimisation.

Retrying produced no such surprise, and the reason it did not is worth one
sentence: the decision is a pure function over a value it is handed, with no
clock, no store, and no per-URL state to grow. There was nowhere for a cost to
hide. The benchmark's useful output is not a timing at all but the **bound** —
3 requests and 2.5 s of backoff for a permanently dead host at the default
budget — because that is the figure the feature has to keep finite, and a
regression in it would be a retry loop rather than a slow retry.

Canonical handling produced one figure worth reading twice, and it is not the
decision cost. The first version of the benchmark reported **61 µs** for a
cross-host claim against 11 µs for a same-host one, which read as though
refusing a claim were five times more expensive than accepting it. It is not.
The rejection branch writes a log record, and the benchmark was timing the
write. Silencing the adapter's logger for the timed loops put the decision at
**13.7 µs** and moved the log cost to its own line, at **54 µs per rejection**
including the record.

Both numbers matter and they answer different questions: what the check costs
on every page, and what a host emitting cross-host claims in volume costs. The
first version answered neither and looked like it answered both, which is
worth remembering as the shape a misleading benchmark takes — not a wrong
number, but a right number labelled as something else.

The per-page figure is **9.1 µs** at a realistic mix, because the overwhelming
majority of claims are a page naming itself and that is the cheapest branch.
Against a fetch measured in tens of milliseconds, canonical handling is
roughly a ten-thousandth of the work of retrieving the page it applies to.

As with retrying, the benchmark's most useful output is a **bound** rather
than a timing: one page can introduce at most one URL through a canonical
claim, and zero across hosts. A page's fifty links are the wider channel by a
factor of fifty, and the crawler already accepts those by design.
