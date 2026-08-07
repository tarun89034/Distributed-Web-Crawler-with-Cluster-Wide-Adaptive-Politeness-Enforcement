# Deployment Guide

How to get a cluster running, and what to decide before you do.

## Before anything

You need Redis, reachable from every node. It holds cluster membership,
liveness, per-domain rate state, and the shared seen-URL filter. One instance
is enough — the crawler asks very little of it and never on the hot path —
but it is a single point of *coordination* and should be treated as one.

You do not need a load balancer, a service registry, a leader, or a
coordination service beyond Redis. Nodes find each other through heartbeats
and reach each other through a static peer list.

## Deciding two things first

**Node identity.** Every node needs a `CRAWLER_NODE_ID` that is stable across
restarts and unique across the cluster. It is the key everything else hangs
off: heartbeats, ring positions, envelope addressing. Two nodes sharing one
would overwrite each other's heartbeats and occupy the same ring positions,
which looks like a cluster that keeps losing a node it never had.

Use the orchestrator's stable identity — a StatefulSet pod name, an instance
ID, a hostname. Do not generate one at startup: a node that comes back with a
new identity is, to the cluster, a different node, and the old one has to be
timed out.

**The peer list.** `CRAWLER_FORWARDING_PEERS` maps every *other* node's
identity to its base URL:

```
CRAWLER_FORWARDING_PEERS=node-b=http://node-b:8900,node-c=http://node-c:8900
```

Static by design. Service discovery would add a dependency to a decision
that changes only when the cluster is resized, and the list is short. Getting
it wrong is not silent: `crawler validate` reports an empty or
self-referential peer list, and a URL that cannot be delivered raises a
permanent forwarding error rather than being dropped.

## Minimum configuration

```sh
CRAWLER_NODE_ID=node-a                      # unique, stable
CRAWLER_REDIS_HOST=redis.internal
CRAWLER_REDIS_PASSWORD=...                  # if Redis is not local
CRAWLER_FORWARDING_LISTEN_HOST=0.0.0.0      # so peers can reach it
CRAWLER_FORWARDING_PEERS=node-b=http://node-b:8900
CRAWLER_OBSERVABILITY_LISTEN_HOST=0.0.0.0   # so probes can reach it
```

Everything else has a default. `crawler validate --show-config` prints the
merged result, which is the thing to read when a node is behaving
unexpectedly — the commonest configuration bug is a variable that was never
read, and a typo is invisible in the environment and obvious in that output.

## Settings that must match across nodes

Three settings are inputs to a computation every node performs independently.
Nodes configured differently compute different answers, and the symptom is
never an error — it is duplicated or missing work.

| Setting | What differs if it differs |
|---|---|
| `CRAWLER_HASH_RING_VIRTUAL_NODES` | Different rings from identical membership, so two nodes disagree about who owns a domain. |
| `CRAWLER_BLOOM_EXPECTED_ITEMS` | Different bit positions for one URL, so two incompatible layouts are written into one filter. |
| `CRAWLER_BLOOM_FALSE_POSITIVE_RATE` | Same. |

Set these in one place — a shared ConfigMap, a base image, a common
environment file — rather than per node.

## Ports

| Port | Purpose | Who reaches it |
|---|---|---|
| `8900` | `POST /enqueue` — work forwarded from peers | Peer nodes only |
| `9100` | `/health`, `/ready`, `/metrics` | Orchestrator and metrics scraper |

Both default to loopback. That is deliberate — a surface should be exposed by
a decision rather than by a default — so a containerised deployment must set
both `LISTEN_HOST` variables to `0.0.0.0` and restrict access at the network
layer instead.

**Neither endpoint authenticates.** The enqueue endpoint accepts crawl work
from anything that can reach it. Put it on a private network, or behind a
network policy that admits only peer nodes. `crawler validate` warns when it
is bound to every interface.

## Starting a node

```sh
crawler validate                 # exits non-zero if this node must not start
crawler serve                    # runs until SIGTERM
crawler crawl --seed https://…   # the same, starting from a URL you name
```

`serve` validates first and refuses to start on a critical failure, so the
explicit `validate` is for humans and CI. Use `--skip-validation` only to
bring up a node whose dependencies are known-broken and which you are trying
to inspect.

**What `serve` does:** crawls, publishes heartbeats, observes the cluster,
detects failures, rebuilds the ring, accepts forwarded envelopes, and answers
probes. It starts in that order inward — probes first, so an orchestrator can
watch it come up; then cluster observation, because a node must be in the ring
before ownership can be resolved for anything, including its own seeds; then
crawling.

`crawl` is `serve` with seeds appended and nothing else, so there is one
startup path rather than two.

**Seeds.** `CRAWLER_SEED_URLS` is a comma-separated list, and it is safe —
intended, in fact — to give **every node the same one**. Each seed is routed
to its owning node like any discovered URL, so the node that owns it queues it
and the others hand it over: the cluster crawls each seed exactly once without
anybody partitioning the list by hand. A node with no seeds is a legitimate
deployment; it crawls what peers forward to it.

**Workers.** `CRAWLER_MAX_CONCURRENT_FETCHES` (default 32) is the size of the
crawl worker pool and therefore the most fetches a node has in flight. Raising
it costs memory and outbound connections; it does not raise the rate any
individual site is crawled at, which is politeness's job and is per-domain.

## Robots enforcement

On by default, and the defaults are the ones to run with. The only setting
that usually needs a deployment decision is what an unreachable `robots.txt`
means:

```sh
# Crawling the open web — leave these alone.
CRAWLER_ROBOTS_ENABLED=true
CRAWLER_ROBOTS_ON_UNREACHABLE=deny

# Crawling infrastructure you operate, where a missing robots.txt means a
# misconfigured web server rather than an unwilling stranger.
CRAWLER_ROBOTS_ON_UNREACHABLE=allow
```

Two things to know before deploying.

**A `5xx` withholds a whole host** for up to `CRAWLER_ROBOTS_TTL_SECONDS` — an
hour by default. That is RFC 9309's guidance and the right default, and it
means one transient outage can stop a host being crawled well after the outage
ends. If the hosts you crawl are flaky, lower the TTL; it shortens the caching
and the denial window together.

**The cache is per node and holds no authority.** It is a copy of what hosts
published, expiring on its own, and nothing derives ownership, scheduling, or
routing from it. Unlike the frontier journal there is nothing to mount and
nothing to keep separate per replica — two nodes briefly holding different
rules for one origin is a disagreement about a file, not a split brain.

Size `CRAWLER_ROBOTS_CACHE_SIZE` above the number of distinct origins a node
expects to crawl; each entry is a few hundred bytes, and past the bound rules
are re-retrieved rather than held. `crawler_robots_evictions_total` says
whether you got it wrong.

## Network egress

**The crawler refuses to connect to non-public addresses, and this is on by
default.** Loopback, RFC 1918 private space, link-local (including the cloud
metadata address `169.254.169.254`), multicast, the unspecified address, and
IPv6 unique-local are all rejected before a connection is made.

### Why this is a security control and not hygiene

A crawler's frontier is filled from page content, and page content is written
by whoever runs the site. That makes *which address does this URL reach?* a
question an attacker gets to influence. Without a guard, one published link is
enough to make the crawler issue a request on a stranger's behalf to something
only the crawler can reach:

```html
<a href="http://169.254.169.254/latest/meta-data/iam/security-credentials/">…</a>
<a href="http://redis:6379/">…</a>
<a href="http://127.0.0.1:9101/metrics">…</a>
```

In the shipped compose topology all three are reachable from inside the
container. The first is an instance's credentials.

### What is checked, and where

The check is on the **resolved address**, never on the URL text, because
`http://localhost/`, `http://127.0.0.1/`, and a hostname whose A record points
at `127.0.0.1` are the same request and only the last is invisible to a
string check. It runs in two places, and both are needed:

| | Covers | Why the other half misses it |
|---|---|---|
| A guarded DNS resolver | Every **hostname**, on the first hop and on every redirect | The connector resolves each hop, so nothing above has to know redirects happen |
| A literal-address check in the fetcher | Hosts that are already **IP literals** | aiohttp skips the resolver entirely for those |

A name resolving to a *mixture* of public and private addresses keeps the
public ones. A host with both a public and an internal interface is a real
configuration, and refusing it outright would block a legitimate site over an
address the crawler was never going to use.

A refused address ends the fetch as a `BlockedAddressError`. It is **not
retried** — the address a name resolves to is not a statement about this
moment — and it does **not** slow the domain down, because it is this
crawler's refusal rather than evidence about the host's capacity.

### Turning it off

```sh
CRAWLER_HTTP_ALLOW_PRIVATE_ADDRESSES=true
```

For the deployment that is *deliberately* crawling its own network — an
intranet index, a staging environment, this project's own test suite against a
local server. It is a single switch rather than a list of permitted ranges, on
the grounds that an operator crawling their own network wants the guard gone
and a partial exemption is a boundary nobody can hold in their head.

Leave it off otherwise. The deployment that needs it knows it does; the
deployment that does not should never find out by being exploited.

## Redirects and robots.txt

**Known limitation, and deliberate for 1.1.0.** `robots.txt` is evaluated once
per dispatched URL, *before* the fetch. Redirects are then followed by the
HTTP client, up to `CRAWLER_HTTP_MAX_REDIRECTS`, and the rules of a host
reached *by redirect* are not consulted.

So a URL on `a.example` that the crawler is permitted to fetch, which
redirects to `b.example`, results in one request to `b.example` without
`b.example`'s rules having been read. The same applies to that hop's
politeness bucket and its ownership: both were resolved for the original host.

### Why this is acceptable at this version

- **It is bounded and small.** One request per redirected URL, not a crawl of
  the destination. Nothing discovered on the redirected page bypasses
  anything: every link it yields re-enters the pipeline at the top, is
  normalised, deduplicated, routed to whoever owns *its* host, and robots-checked
  before it is fetched. The exception does not propagate.
- **The address guard still applies to every hop**, so a redirect cannot be
  used to reach somewhere the crawler must not — see [Network
  egress](#network-egress). The two limitations are independent, and the one
  with security consequences is closed.
- **Closing it properly means redesigning redirect handling** — following hops
  manually so each can be checked, which changes timeout accounting, the
  redirect-loop detection, and the meaning of `final_url`. That is a
  behavioural change to the fetch path, and shipping it alongside a security
  fix would put two things in one release note.

### What an operator should know

If you crawl a corpus with heavy cross-host redirection and strict robots
requirements, set `CRAWLER_HTTP_MAX_REDIRECTS=0`. Redirects are then not
followed at all, the `3xx` is recorded as the response it is, and the
`Location` target is only ever fetched if it is discovered as an ordinary
link — with its own robots check, on the node that owns it.

That is the conservative configuration, and it is one setting.

## Event dispatch

On by default, inline by default, and the defaults are the ones to run with.
Nothing needs mounting, sizing, or sharing: the dispatcher and its subscribers
are per-node in-memory state that starts empty and is discarded on exit.

```sh
# The default. Subscribers are in-process counters; delivery is immediate.
CRAWLER_EVENTS_ENABLED=true
CRAWLER_EVENTS_ASYNC=false
```

Switch to `CRAWLER_EVENTS_ASYNC=true` only when a subscriber you have added
does real work — the built-in three do not. Deferred delivery means a slow
subscriber costs backlog instead of crawl time, at the price of a queue that
drops the newest events when full. Size `CRAWLER_EVENTS_QUEUE_CAPACITY` above
the burst you expect between drains and watch `crawler_events_dropped_total`.

Turning eventing off removes the machinery entirely rather than idling it. The
events themselves survive as log records either way, so what is lost is the
`crawler_events_*` metrics, the `crawler_events_observed_total` breakdown, the
uniform event stream, and the flight recorder — the surfaces, not the facts.

## Retrying failed fetches

On by default, and the defaults are the ones to run with. Nothing needs
mounting or sizing: the attempt count rides on the queue entry, so it is
journalled with the entry when durability is on and needs no store of its own.

```sh
# The default: three attempts per URL, backing off 1s then 2s, with jitter.
CRAWLER_RETRY_ENABLED=true
CRAWLER_RETRY_MAX_ATTEMPTS=3
```

Two things worth deciding deliberately.

**How much you are willing to spend proving a host is down.** At the default
budget a permanently unreachable host costs 3 requests and 2.5 s of backoff
per URL. At `MAX_ATTEMPTS=10` it costs 10 requests and 171 s. Raising it buys
recovery from longer outages and pays for it in requests against hosts that
are not coming back — and a large crawl hitting a whole datacentre outage pays
that per URL, not per host.

**Whether a `503` is a page.** With retrying on, a status in
`CRAWLER_RETRY_STATUS_CODES` short-circuits before the parser and the URL is
requeued. With it off, that response reaches the parser like any other, which
is what happened before this feature existed. If you are diffing crawl output
across the upgrade, that is the behaviour that changed.

Leave `CRAWLER_RETRY_JITTER=true` in any multi-node deployment. Without it,
nodes that failed against a host at the same instant return to it at the same
instant.

## Durability

Off by default. A node with `CRAWLER_FRONTIER_DURABLE=false` loses its queue
on restart — the URLs are rediscovered by whichever node owns them, but the
work of discovering them is gone, and `crawler serve` reports how many it
dropped. Turn it on for anything long-running:

```sh
CRAWLER_FRONTIER_DURABLE=true
CRAWLER_FRONTIER_PATH=/var/lib/crawler/frontier.db
```

Three things to get right when you do.

**The journal is per node.** Two nodes sharing one file would each recover the
other's URLs and crawl domains they do not own, which is the one way to break
derived ownership without touching the ring. Give each node its own path, and
in a container give each replica its own volume — a `StatefulSet` with a
per-replica claim, not a `Deployment` with a shared one.

**It must outlive the container.** A journal on the container filesystem is a
journal that is deleted exactly when it is needed. Mount it.

**Size the volume for the frontier, not the crawl.** About 240 bytes per
queued URL, so a 100,000-URL frontier is roughly 24 MiB. It does not grow
with pages crawled — dispatched rows are removed — so this is bounded by
`CRAWLER_FRONTIER_MAX_SIZE` rather than by how long the node runs.

`CRAWLER_FRONTIER_SYNCHRONOUS` decides what a crash may cost. `normal`, the
default, survives a process kill and an OS crash and can lose the last few
commits to sudden power loss. `full` survives power loss and fsyncs every
commit, which measured 479 µs against 86 µs — worth it for a node on hardware
that loses power, and not otherwise.

Startup recovery is automatic and needs no operator action. It runs before
seeding, so a restarted node resumes its queue rather than putting a fresh
seed list in front of it, and `crawler validate` reports the journal's path
and level before the node starts.

## Container

The repository ships a production Dockerfile. Build it:

```sh
docker build -t distributed-web-crawler:1.1.0 .
```

Four decisions in it are worth knowing, because each is one an operator would
otherwise have to make.

**Two stages.** Everything needed to build an environment — uv, a resolver, a
toolchain — is discarded, and the runtime image receives an installed
virtualenv and nothing else. No package manager, no lock file, no build tools
in the shipped image. It comes out around 210 MB.

**Reproducible, in the sense that matters.** Base images pinned to a patch
tag, uv pinned to a version, and `uv sync --frozen`, which installs exactly
what `uv.lock` records or fails rather than quietly re-resolving. Two builds
of one commit install identical dependencies. They are not bit-identical
images; see [Release.md](Release.md) for what that would additionally take.

**Non-root, at a fixed uid.** The image runs as uid 10001, and the uid is
fixed rather than merely named because a volume mounted for the frontier
journal is owned by a *number* on the host.

**Exec-form entrypoint, no shell.** The crawler installs SIGTERM and SIGINT
handlers and stops in four ordered phases. A shell at PID 1 would swallow the
signal and every one of those phases would be lost to a kill.

The image sets three defaults that differ from the application's own:
`CRAWLER_OBSERVABILITY_LISTEN_HOST` and `CRAWLER_FORWARDING_LISTEN_HOST` to
`0.0.0.0`, and `CRAWLER_REDIS_HOST` to `redis`. Both listen addresses default
to loopback in the schema deliberately — exposing a node should be a decision
rather than an accident — and inside a container the network namespace has
already made that decision. The reasoning lives in the image, where it
belongs, rather than in a configuration schema that has no idea it is in a
container.

### Health check

The image declares one, probing `/health` over HTTP with Python's own
`urllib` rather than installing curl for the purpose:

```
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3
```

Probing over HTTP rather than reading state directly is the point: it is the
only version that also proves the server is up. `/health` answers `200` for
`degraded`, which is what you want — a node that cannot reach Redis is
degraded and still crawling what it owns.

### Shutdown

**Allow at least 10 seconds**, and 30 is better. The stop sequence closes the
inbound endpoint, waits up to 5 seconds for in-flight work, withdraws the
node's heartbeat, and releases its pools. A shorter grace period converts an
orderly stop into a kill, which costs peers the whole unavailability threshold
before they notice a node that could have told them.

Measured on the shipped image: `docker stop` completes in about 6 seconds with
exit code 0, having run all four phases.

### Development cluster

`docker-compose.yml` runs Redis and one to three nodes:

```sh
docker compose up --build                        # one node
docker compose --profile cluster up --build      # three
docker compose --profile metrics up --build      # add Prometheus on :9090
```

It is a development environment, not a production manifest — it binds to
loopback, keeps no Redis persistence, and gives every node a fixed identity —
but it is the real image running the real code.

Expect `transient forwarding failure` warnings in the first second or two of a
cluster start. Nodes coming up together open forwarding clients before their
peers' inbound endpoints are listening. Nothing is lost: every node is given
the same seed list, so the node that *owns* a seed places it locally whether
or not anyone managed to forward a copy.

Each node gets its own named volume. **Never share one**: a frontier journal
is one node's pending work, and two nodes on one file would each recover the
other's URLs and crawl domains they do not own — the one way to break derived
ownership without touching the ring.

## Orchestrator probes

```yaml
livenessProbe:
  httpGet: { path: /health, port: 9100 }
  initialDelaySeconds: 10
  periodSeconds: 30
  failureThreshold: 3

readinessProbe:
  httpGet: { path: /ready, port: 9100 }
  periodSeconds: 5
```

The two are genuinely different questions and must not be pointed at the same
path:

- `/health` — is this process working? A failure **restarts** it.
- `/ready` — has it finished starting? A failure **takes it out of rotation**
  and leaves it running.

`/health` answers `200` for both healthy and degraded. A node whose Redis has
gone away is degraded and still useful: it crawls the domains it holds and
still accepts forwarded envelopes. Restarting it would achieve nothing, and
restarting every node at once — which is what a cluster-wide Redis outage
would do — would turn one component's outage into a total one.

Use a `terminationGracePeriodSeconds` of at least `15`.

## Scaling

**Adding a node.** Give it an identity, add it to every peer list, start it.
It publishes a heartbeat, peers observe it on their next cycle, and every
ring rebuilds to include it. About `1/N` of domains move onto the new node
and no domain moves between two existing nodes.

**Removing a node.** Send `SIGTERM`. The stop sequence withdraws its
heartbeat, so peers see the departure on their next observation rather than
waiting out the unavailability threshold. Then remove it from the peer lists.

Both are safe with the cluster running. Neither needs a quiet period, a
drain command, or coordination between nodes.

## Sizing Redis

Small. For a million-URL crawl across ten nodes:

| Key | Size |
|---|---|
| `crawler:seen-urls` | ~1.2 MiB per million URLs at a 1% error rate |
| `ring:nodes` | ten short strings |
| `heartbeat:{id}` | ten small documents, each with a TTL |
| `domain_rate:{d}` | one small document per domain contacted |

The seen-URL filter dominates and is sized by `CRAWLER_BLOOM_EXPECTED_ITEMS`,
not by actual usage — it is allocated up front. Size it for the crawl you
intend rather than the one you have started, because it cannot be grown in
place: exceeding its capacity does not fail, it raises the error rate, and
the crawler quietly stops discovering pages. See the
[high Bloom occupancy runbook](Runbooks.md#high-bloom-occupancy).

## Verifying a deployment

```sh
crawler validate              # every startup check, against the real Redis
crawler status                # health, readiness, and every metric
crawler ring                  # what this node believes the cluster is
curl localhost:9100/health
curl localhost:9100/metrics
```

On a healthy three-node cluster, `crawler ring` reports three members on
every node, and `crawler status` reports `cluster_observed_nodes` of 3 on
every node. If the counts differ between nodes, one of them cannot see the
others — start at the [node unavailable runbook](Runbooks.md#node-unavailable).
