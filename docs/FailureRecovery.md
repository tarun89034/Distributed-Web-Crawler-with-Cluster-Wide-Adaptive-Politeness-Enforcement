# Failure Recovery Guide

What happens when a node dies, what the cluster does about it, and how long
each step takes.

For the operational response, see the
[node unavailable runbook](Runbooks.md#node-unavailable). This explains the
mechanism so the runbook's instructions make sense.

## The short version

A node that stops publishing is **suspected**, then **unavailable**, then
removed from the ring. Its domains move onto the survivors. When it comes
back it is **recovered**, rejoins the ring, and takes them back.

Nothing hands a domain from one node to another. Membership changes, every
node recomputes the same ring from it, and ownership follows as arithmetic.
That is why there is no consensus, no leader, no lock, and no migration
protocol anywhere in this system.

## The states

```
                    observed
   (unseen) ─────────────────────▶ HEALTHY ◀───────────┐
       │                            │  ▲               │
       │ missing ≥ suspect          │  │ observed      │ observed
       │                 missing ≥  │  │               │
       ▼                  suspect   ▼  │               │
   SUSPECTED ◀──────────────────────┘  │           RECOVERED
       │  ▲                            │               ▲
       │  │ observed ─────────────────────────────────▶│
       │  │                                            │
       │ missing ≥ unavailable                         │
       │ AND silent ≥ liveness timeout                 │
       ▼                                               │
  UNAVAILABLE ───────────── observed ──────────────────┘
```

| State | Means | Costs the node |
|---|---|---|
| `HEALTHY` | Observed recently enough | — |
| `SUSPECTED` | Absent from enough observations to report | Nothing, by default |
| `UNAVAILABLE` | Absent long enough to stop waiting | Its place on the ring |
| `RECOVERED` | Seen again after being degraded | — |

**A healthy node is never concluded unavailable in one step.** The only edge
into `UNAVAILABLE` starts at `SUSPECTED`, and configuration that would allow
the shortcut is rejected at load rather than merely discouraged.

## Why suspicion costs nothing

A rolling deploy, a garbage-collection pause, a slow Redis read, a node being
restarted: every one of these produces `SUSPECTED` on a cluster that is
working perfectly. If suspicion moved domains, a cluster would spend its time
reassigning work every time anything restarted — twice per event, once away
and once back — and each reassignment throws away the politeness state of two
nodes and strands whatever the departing one had queued, journalled or not:
a journal only helps a node that comes back to the same domains.

So the interval between the two thresholds is deliberate slack: a window in
which the cluster has *noticed* and has not yet *acted*.

`CRAWLER_FAILURE_KEEP_SUSPECTED_IN_RING=false` changes this. It reacts sooner
to real failures and churns the ring on every transient blip. Only sensible
on a network where a missed observation reliably means a real failure.

## How long it takes

Eviction needs **both** a run of observations and elapsed wall time:

```
eviction ≈ max(
    unavailable_threshold × monitor_interval,   4 × 10s = 40s
    liveness_timeout                                    = 15s
)
        ≈ 40s with the defaults
```

Both conditions exist because either alone is wrong. Counting observations
alone would make the cluster's patience depend on how often it happens to
look — halving the monitor interval would halve every timeout, which nobody
would think of as a policy change. The wall-clock floor keeps "how long we
wait for a peer" expressed in seconds.

`crawler validate` reports the resulting figure and warns when the two halves
disagree about which one governs.

| Setting | Default | Effect |
|---|---|---|
| `CRAWLER_HEARTBEAT_INTERVAL_SECONDS` | 5 | How often a node announces itself |
| `CRAWLER_HEARTBEAT_MONITOR_INTERVAL_SECONDS` | 10 | How often it looks at its peers |
| `CRAWLER_HEARTBEAT_LIVENESS_TIMEOUT_SECONDS` | 15 | Wall-clock floor on eviction |
| `CRAWLER_FAILURE_SUSPECT_THRESHOLD` | 2 | Observations before suspicion |
| `CRAWLER_FAILURE_UNAVAILABLE_THRESHOLD` | 4 | Observations before eviction |

## What eviction actually costs

Removing one node from a cluster of *N* moves about `1/N` of domains, and
moves them **only onto surviving nodes** — never between two nodes that both
stayed. Measured over 20,000 domains:

| Cluster | Removed | Domains moved | Ideal `1/N` |
|---|---|---|---|
| 100 nodes | 1 | 0.91% | 1.00% |
| 1,000 nodes | 1 | 0.10% | 0.10% |

So a node failing in a 100-node cluster disturbs about one domain in a
hundred. The other ninety-nine keep their owner, their frontier, and their
politeness state.

The ring rebuild itself costs 1.2 ms at 100 nodes and 16 ms at 1,000, once
per failure. A quiet observation cycle — which is what a healthy cluster runs
forever — costs 0.5 ms and 5 ms respectively.

## What recovery costs

Nothing beyond the same rebuild in reverse. The returning node publishes a
heartbeat, peers observe it, and every ring rebuilds to include it. The
assignment afterwards is **byte-identical** to the one before it left,
because the ring is a pure function of membership.

There is no hand-off, no state transfer, no reconciliation step, and no
command to run.

## What is lost

| Lost | Why | Recovered how |
|---|---|---|
| The node's queued URLs | Only when `CRAWLER_FRONTIER_DURABLE` is off | Rediscovered by whichever node owns them now |
| Its adaptive rates | Per-process, by design | Re-learned in a few responses per domain |
| Its politeness state | Per-process | Rebuilt on first contact with each domain |
| Nothing else | | |

Discovered URLs are already in Redis — the Bloom filter is written through on
every check — so nothing about crawl coverage depends on a node surviving.

**With durability on, the first row does not apply to a node that comes back.**
Its queue was journalled as it changed, and a restart replays it in arrival
order and resumes. The distinction that matters is between the two kinds of
loss:

- A node that **dies and is replaced** loses its queue to the cluster
  regardless, because its domains have moved to the survivors and its journal
  belongs to a host that is gone. Durability does not help here, and does not
  need to: the survivors rediscover those URLs through ordinary crawling.
- A node that **restarts in place** — a redeploy, a kill, an OOM, a reboot —
  keeps its queue. That is the common case by a wide margin, and it is the one
  durability is for.

A restarted node re-fetches a small, bounded number of pages: those it had
dispatched but not confirmed finished, plus however many of the recently
completed ones are still inside the in-flight retention window. That is
deliberate. The alternative to fetching a page twice is losing it for good,
since the Bloom filter has already recorded it and no later page can
reintroduce it.

An **orderly** stop loses less: it withdraws the node's heartbeat before
exiting, so peers see the departure on their next observation rather than
waiting out the 40-second threshold. That is the whole reason
`GracefulShutdown` writes to Redis at all.

## The two refusals

A rebuild can take a working cluster out of service, so it declines in two
situations. Both are worth knowing about because both look like the crawler
failing to act.

**The local node is never removed.** A node knows it is running; that is the
one liveness fact it does not have to infer. Letting a node evict itself
because its own store read came back short would take a healthy node out of
service on the least reliable evidence available.

**An empty conclusion is not acted on.** If a node can see no peers at all —
before its first observation, or during a total Redis outage — the
participating set is empty. Acting on it would strip the ring down to that
node alone, and on a symmetric partition *every* node would do the same
simultaneously, each claiming the entire keyspace. So the rebuild declines
and logs at WARNING:

```json
{"level":"WARNING","message":"ring rebuild declined",
 "reason":"no node was concluded to participate; keeping the previous membership"}
```

The trade-off is stated rather than hidden: if every peer really has died,
this node waits instead of taking over. "All my peers are gone" and "I cannot
see my peers" are the same observation, and the second is far more common.

## Failure modes, and what each does

| What happens | Cluster behaviour | Action |
|---|---|---|
| Node crashes | Suspected, then evicted after ~40s. Domains move. | [Runbook](Runbooks.md#node-unavailable) |
| Node stopped with `SIGTERM` | Heartbeat withdrawn; departure seen on the next observation. | None |
| Node restarts inside the threshold | Suspected, then recovered. Ring never changes. | None |
| Network partition | Each side evicts what it cannot see. Both keep working. | Heal the network; the ring converges by itself |
| One node isolated | It declines to rebuild and keeps its last ring. | Heal the network |
| Redis down | No node concludes anything. Rings frozen, crawling continues. | [Runbook](Runbooks.md#redis-unavailable) |
| Redis wiped | Nodes repopulate membership themselves. Seen-URL filter starts empty. | None; expect re-crawling |
| Clock skew between nodes | Harmless. Liveness is key existence, not timestamp comparison. | None |

The clock-skew row is worth dwelling on: heartbeats expire by Redis TTL
rather than by any node comparing its clock to another's. That removes the
single commonest source of bugs in liveness code.

## Verifying recovery works

The chaos suite runs every scenario in the table above and asserts the
cluster comes back:

```sh
uv run pytest tests/test_chaos.py -v
```

Each scenario breaks something real — a store that raises the error its
adapter raises, a partition that hides nodes from readers while they keep
publishing — and asserts both that the cluster survives and that it recovers.
The composite scenario runs a crash, a store outage, and a partition in
sequence on one cluster and asserts that every node ends with one agreed ring
and one owner per domain.
