"""Immutable configuration dataclasses.

Each section validates its own invariants in ``__post_init__``, so an
``ApplicationConfig`` that exists is guaranteed to be internally consistent.
Values are primitives by design: conversion into domain value objects (for
example ``NodeID``) happens at the composition root, keeping configuration
independent of the domain model.
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType
from typing import Final

from crawler.core.exceptions import ConfigurationError

_VALID_LOG_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"})

# Durability levels the frontier journal accepts. Deliberately a closed set
# of the two that differ in what they survive: SQLite's `off` survives
# neither a crash nor a power cut, which is not durability by any reading.
_VALID_SYNCHRONOUS = frozenset({"normal", "full"})

# Guards against a typo turning into gigabytes of ring entries.
_MAX_VIRTUAL_NODES_PER_NODE = 65_536

#: A ``robots.txt`` that could not be retrieved forbids everything on its
#: host. RFC 9309 §2.3.1.4's guidance, and the default.
ON_UNREACHABLE_DENY = "deny"

#: A ``robots.txt`` that could not be retrieved restricts nothing.
ON_UNREACHABLE_ALLOW = "allow"

_VALID_ON_UNREACHABLE = frozenset({ON_UNREACHABLE_DENY, ON_UNREACHABLE_ALLOW})

# RFC 9309 §2.5 requires crawlers to parse at least the first 500 KiB, so a
# cap below it could discard rules a host is entitled to assume were read.
_MIN_ROBOTS_BYTES = 500 * 1024

#: Response statuses a fetch is retried for by default.
#:
#: Every one of them is the server saying *not now* rather than *not this*.
#: ``408`` and ``425`` are the request arriving badly timed, ``429`` is the
#: rate this crawler chose being wrong, and ``500``, ``502``, ``503`` and
#: ``504`` are the origin or something in front of it failing to serve a page
#: it has no quarrel with. A ``404``, ``403`` or ``410`` is deliberately
#: absent: those are answers about the resource, and asking again produces the
#: same answer at the cost of another request.
DEFAULT_RETRY_STATUS_CODES: Final = (408, 425, 429, 500, 502, 503, 504)


def _require(condition: bool, message: str) -> None:
    """Raise :class:`ConfigurationError` with ``message`` unless ``condition``."""
    if not condition:
        raise ConfigurationError(message)


class LogFormat(StrEnum):
    """Output encoding of log records."""

    JSON = "json"
    TEXT = "text"


@dataclass(frozen=True, slots=True, kw_only=True)
class CrawlerConfig:
    """Identity and crawl-behaviour settings for this node.

    Attributes:
        node_id: Stable identifier of this node within the cluster.
        max_depth: Maximum link distance from a seed URL.
        max_concurrent_fetches: Upper bound on simultaneous in-flight fetches.
        user_agent: User-Agent header presented to crawled sites.
        request_timeout_seconds: Per-request timeout budget.
        seed_urls: URLs the crawl starts from, at depth 0. Empty by default,
            which is a node that crawls only what peers forward to it — a
            perfectly ordinary way to run one, and the reason an empty list is
            not an error.

            Every node may safely be given the **same** list. A seed is routed
            like any other URL, so each one is queued by whichever node owns
            its domain and ignored by the rest; identical configuration across
            the cluster therefore crawls each seed exactly once. That is why
            this is a per-node setting and not something that has to be
            partitioned by hand.

            Held as a tuple rather than a list so the section stays immutable
            like every other, and validated only for emptiness here: whether a
            string is a usable URL is the URL value object's judgement to
            make, and duplicating it would give two answers.
    """

    node_id: str
    max_depth: int
    max_concurrent_fetches: int
    user_agent: str
    request_timeout_seconds: float
    seed_urls: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        _require(bool(self.node_id), "crawler node_id must not be empty")
        _require(self.max_depth >= 0, f"max_depth must be >= 0, got {self.max_depth}")
        _require(
            self.max_concurrent_fetches >= 1,
            f"max_concurrent_fetches must be >= 1, got {self.max_concurrent_fetches}",
        )
        _require(bool(self.user_agent), "user_agent must not be empty")
        _require(
            self.request_timeout_seconds > 0,
            f"request_timeout_seconds must be > 0, got {self.request_timeout_seconds}",
        )
        for seed in self.seed_urls:
            _require(bool(seed.strip()), "crawler seed url must not be empty")


@dataclass(frozen=True, slots=True, kw_only=True)
class HeartbeatConfig:
    """Liveness signalling settings.

    Attributes:
        interval_seconds: How often each node emits a heartbeat.
        liveness_timeout_seconds: Silence a node must accumulate before it
            can be concluded unavailable; must exceed the interval. Read by
            :class:`FailureDetectionConfig`'s policy as a wall-clock floor on
            eviction — necessary but not sufficient on its own, since enough
            consecutive observations must agree as well.
        ttl_seconds: Expiry applied to each stored heartbeat entry. Must
            exceed the interval so a live node's entry never lapses between
            beats; a dead node's entry disappears on its own.
        monitor_interval_seconds: How often the cluster is observed. Separate
            from ``interval_seconds`` because publishing and observing answer
            to different costs: publishing is one write per node, observing
            scans every heartbeat in the cluster, so it is normally the
            slower of the two.
    """

    interval_seconds: float
    liveness_timeout_seconds: float
    ttl_seconds: float
    monitor_interval_seconds: float = 10.0

    def __post_init__(self) -> None:
        _require(
            self.interval_seconds > 0,
            f"heartbeat interval_seconds must be > 0, got {self.interval_seconds}",
        )
        _require(
            self.liveness_timeout_seconds > self.interval_seconds,
            "liveness_timeout_seconds must exceed interval_seconds "
            f"({self.liveness_timeout_seconds} <= {self.interval_seconds})",
        )
        _require(
            self.ttl_seconds > self.interval_seconds,
            "heartbeat ttl_seconds must exceed interval_seconds, or entries expire "
            f"between beats ({self.ttl_seconds} <= {self.interval_seconds})",
        )
        _require(
            self.monitor_interval_seconds > 0,
            f"heartbeat monitor_interval_seconds must be > 0, got {self.monitor_interval_seconds}",
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class FailureDetectionConfig:
    """When a node stops counting as available, and what follows from that.

    Everything here is a *policy* dial, which is why it lives apart from
    :class:`HeartbeatConfig`: publishing and observing are mechanism and have
    one right answer, while how long to wait before giving up on a peer
    depends on the network, the deployment, and how expensive it is to be
    wrong. Tuning these should never require touching the code that reads the
    coordination store.

    Attributes:
        enabled: Whether verdicts are reached and acted on at all. Turning it
            off leaves the cluster observing itself exactly as it did before
            this milestone — heartbeats published, membership recorded, no
            node ever removed. Useful for bringing a new cluster up, where
            watching the detector's conclusions before letting them change
            the ring is the cautious order to do things in.
        heartbeat_timeout_seconds: How stale a node's heartbeat may be while
            still counting as present. This catches the case the store's TTL
            cannot: a heartbeat key that has not yet expired but whose
            contents are old, which happens whenever the TTL is generous
            relative to the publishing interval. Presence in an observation
            is necessary but not sufficient.
        suspect_threshold: Consecutive observations a node must be
            absent-or-stale in before it is suspected. Must be at least 1.
        unavailable_threshold: Consecutive observations before it is
            concluded unavailable. Must exceed ``suspect_threshold`` — the
            state machine is required to pass through ``SUSPECTED``, and
            configuration that would let a node be evicted on the same
            observation it was first missed is rejected here rather than
            merely discouraged elsewhere.
        keep_suspected_in_ring: Whether suspected nodes keep their domains.
            Defaults to ``True``, which is the conservative choice: suspicion
            is meant to be reversible, and a cluster that reassigns work
            every time a node is briefly slow spends its time moving domains
            instead of crawling. Setting it ``False`` reacts sooner at the
            cost of churning the ring on every transient blip, and is only
            sensible on a network where a missed observation reliably means a
            real failure.
    """

    enabled: bool = True
    heartbeat_timeout_seconds: float = 30.0
    suspect_threshold: int = 2
    unavailable_threshold: int = 4
    keep_suspected_in_ring: bool = True

    def __post_init__(self) -> None:
        _require(
            self.heartbeat_timeout_seconds > 0,
            f"heartbeat_timeout_seconds must be > 0, got {self.heartbeat_timeout_seconds}",
        )
        _require(
            self.suspect_threshold >= 1,
            f"suspect_threshold must be >= 1, got {self.suspect_threshold}",
        )
        _require(
            self.unavailable_threshold > self.suspect_threshold,
            "unavailable_threshold must exceed suspect_threshold, or a node would be "
            "evicted without ever being suspected "
            f"({self.unavailable_threshold} <= {self.suspect_threshold})",
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class RedisConfig:
    """Connection settings for the Redis coordination backend.

    Attributes:
        host: Redis server hostname.
        port: Redis server port.
        db: Redis logical database index.
        password: Optional authentication secret.
        connection_timeout_seconds: Timeout for establishing a connection and
            for individual command round trips.
        max_connections: Upper bound on the shared connection pool.
        max_retry_attempts: Total attempts for a transient failure, including
            the first. ``1`` disables retrying.
        retry_base_delay_seconds: Delay before the first retry; doubles on
            each subsequent attempt.
        retry_max_delay_seconds: Ceiling applied to the backoff delay.
    """

    host: str
    port: int
    db: int
    password: str | None
    connection_timeout_seconds: float
    max_connections: int
    max_retry_attempts: int
    retry_base_delay_seconds: float
    retry_max_delay_seconds: float

    def __post_init__(self) -> None:
        _require(bool(self.host), "redis host must not be empty")
        _require(1 <= self.port <= 65535, f"redis port must be in 1..65535, got {self.port}")
        _require(self.db >= 0, f"redis db must be >= 0, got {self.db}")
        _require(
            self.max_connections >= 1,
            f"redis max_connections must be >= 1, got {self.max_connections}",
        )
        _require(
            self.max_retry_attempts >= 1,
            f"redis max_retry_attempts must be >= 1, got {self.max_retry_attempts}",
        )
        _require(
            self.retry_base_delay_seconds > 0,
            f"redis retry_base_delay_seconds must be > 0, got {self.retry_base_delay_seconds}",
        )
        _require(
            self.retry_max_delay_seconds >= self.retry_base_delay_seconds,
            "redis retry_max_delay_seconds must be >= retry_base_delay_seconds "
            f"({self.retry_max_delay_seconds} < {self.retry_base_delay_seconds})",
        )
        _require(
            self.connection_timeout_seconds > 0,
            f"redis connection_timeout_seconds must be > 0, got {self.connection_timeout_seconds}",
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class BloomFilterConfig:
    """Sizing parameters for the seen-URL Bloom filter.

    Attributes:
        key: Redis key under which the filter is stored.
        expected_items: Anticipated number of distinct URLs.
        false_positive_rate: Acceptable probability of a false positive.
    """

    key: str
    expected_items: int
    false_positive_rate: float

    def __post_init__(self) -> None:
        _require(bool(self.key), "bloom filter key must not be empty")
        _require(
            self.expected_items >= 1,
            f"bloom expected_items must be >= 1, got {self.expected_items}",
        )
        _require(
            0 < self.false_positive_rate < 1,
            f"bloom false_positive_rate must be in (0, 1), got {self.false_positive_rate}",
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class HashRingConfig:
    """Consistent-hash ring sizing.

    Attributes:
        virtual_nodes_per_node: Ring positions each physical node occupies.
            Higher values even out distribution at a linear memory cost; 128
            keeps per-node load within a few percent of fair for small
            clusters.
    """

    virtual_nodes_per_node: int

    def __post_init__(self) -> None:
        _require(
            1 <= self.virtual_nodes_per_node <= _MAX_VIRTUAL_NODES_PER_NODE,
            f"virtual_nodes_per_node must be in 1..{_MAX_VIRTUAL_NODES_PER_NODE}, "
            f"got {self.virtual_nodes_per_node}",
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class HttpConfig:
    """Settings for the outbound HTTP client.

    Attributes:
        connect_timeout_seconds: Budget for establishing a connection.
        read_timeout_seconds: Budget for any single socket read, which bounds
            a server that dribbles bytes to keep a connection alive.
        total_timeout_seconds: Budget for the whole request including
            redirects and body transfer. The backstop the other two cannot
            provide on their own.
        max_redirects: Redirects followed before giving up.
        max_connections: Total pooled connections across all hosts.
        max_connections_per_host: Pooled connections to any single host. A
            separate, much smaller cap: politeness is enforced by the
            scheduler, and this stops a single slow host from consuming the
            whole pool.
        max_response_bytes: Largest body accepted, measured after
            decompression. Exceeding it abandons the transfer rather than
            buffering to completion.
        accept: Default ``Accept`` header.
        accept_language: Default ``Accept-Language`` header.
    """

    connect_timeout_seconds: float
    read_timeout_seconds: float
    total_timeout_seconds: float
    max_redirects: int
    max_connections: int
    max_connections_per_host: int
    max_response_bytes: int
    accept: str
    accept_language: str
    allow_private_addresses: bool = False

    def __post_init__(self) -> None:
        _require(
            self.connect_timeout_seconds > 0,
            f"connect_timeout_seconds must be > 0, got {self.connect_timeout_seconds}",
        )
        _require(
            self.read_timeout_seconds > 0,
            f"read_timeout_seconds must be > 0, got {self.read_timeout_seconds}",
        )
        _require(
            self.total_timeout_seconds >= self.connect_timeout_seconds,
            "total_timeout_seconds must be >= connect_timeout_seconds "
            f"({self.total_timeout_seconds} < {self.connect_timeout_seconds})",
        )
        _require(self.max_redirects >= 0, f"max_redirects must be >= 0, got {self.max_redirects}")
        _require(
            self.max_connections >= 1,
            f"max_connections must be >= 1, got {self.max_connections}",
        )
        _require(
            1 <= self.max_connections_per_host <= self.max_connections,
            "max_connections_per_host must be in 1..max_connections "
            f"({self.max_connections_per_host} vs {self.max_connections})",
        )
        _require(
            self.max_response_bytes >= 1,
            f"max_response_bytes must be >= 1, got {self.max_response_bytes}",
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class FrontierConfig:
    """Local frontier sizing and fairness settings.

    Attributes:
        max_size: Capacity of the local frontier. Reaching it raises
            ``FrontierFullError`` rather than dropping URLs.
        aging_interval_cycles: Scheduling cycles a waiting entry must endure
            before it is promoted one priority level. Lower values favour
            fairness, higher values favour strict priority ordering. See
            ``docs/Architecture.md`` for the ageing algorithm.
        durable: Whether queued work survives the process. Off keeps the
            frontier purely in memory, which is what a test and a throwaway
            run want; on journals every change to ``storage_path`` and
            recovers from it at startup. Ordering, ageing, and capacity are
            identical either way — durability changes only whether the queue
            outlives the process.
        storage_path: File the journal is kept in. **Per node, never shared**:
            a frontier is one node's pending work, and two nodes writing one
            file would each recover the other's URLs and crawl domains they
            do not own. Ignored when ``durable`` is off.
        synchronous: SQLite ``synchronous`` level, and therefore exactly what
            a crash may cost. ``normal`` survives process kill and OS crash
            and can lose the last few commits to sudden power loss; ``full``
            survives power loss and pays an fsync per commit. The default is
            ``normal`` because a lost URL is rediscovered by the next page
            that links to it, which is a far cheaper failure than fsyncing
            every enqueue.
        in_flight_retention: How many dispatched-but-unfinished entries the
            journal remembers. A crash restores them all, so this is the
            bound on work-in-progress that survives — and on the duplicate
            fetches a restart costs, since some of those entries had in fact
            finished. Must comfortably exceed
            ``max_concurrent_fetches``; see
            :class:`~crawler.bootstrap.diagnostics.ConfigurationDiagnostics`,
            which warns when it does not.
    """

    max_size: int
    aging_interval_cycles: int
    durable: bool = False
    storage_path: str = "crawler-frontier.db"
    synchronous: str = "normal"
    in_flight_retention: int = 256

    def __post_init__(self) -> None:
        _require(self.max_size >= 1, f"frontier max_size must be >= 1, got {self.max_size}")
        _require(
            self.aging_interval_cycles >= 1,
            f"frontier aging_interval_cycles must be >= 1, got {self.aging_interval_cycles}",
        )
        _require(
            not self.durable or bool(self.storage_path.strip()),
            "frontier storage_path must not be empty when durability is enabled",
        )
        _require(
            self.synchronous in _VALID_SYNCHRONOUS,
            f"frontier synchronous must be one of {sorted(_VALID_SYNCHRONOUS)}, "
            f"got {self.synchronous!r}",
        )
        _require(
            self.in_flight_retention >= 1,
            f"frontier in_flight_retention must be >= 1, got {self.in_flight_retention}",
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class EventingConfig:
    """Domain-event dispatch settings.

    Attributes:
        enabled: Whether events are dispatched at all. Off means the services
            are handed no publisher and no dispatch machinery exists — the
            same absent-collaborator pattern robots enforcement uses, so a
            node that is not dispatching has nothing running rather than
            something running and delivering to nobody.
        asynchronous: Whether delivery is decoupled from publication. Off —
            the default — delivers to every subscriber inside ``publish``,
            which is the simplest correct design while every subscriber is
            an in-process counter costing microseconds. On, events are
            queued and delivered by a background task, so a slow subscriber
            costs backlog instead of crawl time; the price is that delivery
            now happens *after* the fact it describes, and that a queue that
            fills starts dropping.
        queue_capacity: Events the asynchronous queue holds before it starts
            refusing new ones. Dropping the newest is deliberate: an
            observability queue must never apply backpressure to the crawl
            it observes, and the alternative — evicting the oldest — would
            silently rewrite history that subscribers have partially seen.
            Ignored when dispatch is inline.
        metrics_subscriber: Whether the per-event-type counters run.
        logging_subscriber: Whether the uniform event log stream runs. It
            logs at DEBUG, because the services already log their own events
            at INFO with richer context; this subscriber exists to give one
            machine-readable stream in one shape, not to double every line.
        diagnostics_subscriber: Whether the flight recorder runs — a bounded
            ring of the most recent events, for reading *backwards* from a
            fault after the log has rolled.
    """

    enabled: bool = True
    asynchronous: bool = False
    queue_capacity: int = 4096
    metrics_subscriber: bool = True
    logging_subscriber: bool = True
    diagnostics_subscriber: bool = True

    def __post_init__(self) -> None:
        _require(
            self.queue_capacity >= 1,
            f"eventing queue_capacity must be >= 1, got {self.queue_capacity}",
        )

    @property
    def any_subscriber(self) -> bool:
        """Whether at least one built-in subscriber is switched on."""
        return self.metrics_subscriber or self.logging_subscriber or self.diagnostics_subscriber


@dataclass(frozen=True, slots=True, kw_only=True)
class RobotsConfig:
    """Robots Exclusion Protocol enforcement.

    Attributes:
        enabled: Whether ``robots.txt`` is obeyed. **On by default**, unlike
            every other switch in this file. The others trade cost against
            capability and a node may reasonably decline either way; this one
            decides whether the crawler behaves responsibly toward hosts that
            have said what they want, and a crawler that has to be *asked* to
            respect them has the default the wrong way round. Off exists for
            tests, and for crawling infrastructure whose operator is the one
            running the crawler.
        ttl_seconds: How long retrieved rules are used before the host is
            asked again — and, because an unreachable host is cached too, how
            long a ``5xx`` withholds a host under the default
            ``on_unreachable``. That second effect is the one to size for: an
            hour of caching saves a host thousands of requests, and an hour of
            denial after a transient outage is a long time to stop crawling
            it. Lower this if hosts you crawl are flaky.
        cache_size: Origins whose rules are held at once. The least recently
            used is dropped past this, so a crawl spread across more origins
            than this re-retrieves rather than growing without bound.
        max_bytes: How much of a ``robots.txt`` is read. RFC 9309 §2.5 sets
            the floor at 500 KiB and permits ignoring the rest; a file past
            this is parsed up to the limit rather than rejected, since a host
            with an enormous rules file has still said something about its
            first several thousand paths.
        on_unreachable: What a ``5xx`` or an unanswered request means —
            ``deny`` or ``allow``. Defaults to ``deny``, which is RFC 9309
            §2.3.1.4's guidance and the only choice that fails safe: a host
            that cannot tell the crawler what it wants has not consented to
            being crawled. ``allow`` exists for deployments crawling their own
            infrastructure, where an unreachable ``robots.txt`` means a
            misconfigured web server rather than an unwilling stranger.

    Note that a ``4xx`` is not covered by ``on_unreachable`` and never will
    be. A host answering ``404`` has successfully told the crawler it
    publishes no rules, which is a definite answer meaning "nothing is
    restricted" — not a failure to answer.
    """

    enabled: bool = True
    ttl_seconds: float = 3600.0
    cache_size: int = 4096
    max_bytes: int = 512 * 1024
    on_unreachable: str = ON_UNREACHABLE_DENY

    def __post_init__(self) -> None:
        _require(
            self.ttl_seconds > 0,
            f"robots ttl_seconds must be > 0, got {self.ttl_seconds}",
        )
        _require(
            self.cache_size >= 1,
            f"robots cache_size must be >= 1, got {self.cache_size}",
        )
        _require(
            self.max_bytes >= _MIN_ROBOTS_BYTES,
            f"robots max_bytes must be >= {_MIN_ROBOTS_BYTES} so a realistic "
            f"robots.txt is read in full, got {self.max_bytes}",
        )
        _require(
            self.on_unreachable in _VALID_ON_UNREACHABLE,
            f"robots on_unreachable must be one of {sorted(_VALID_ON_UNREACHABLE)}, "
            f"got {self.on_unreachable!r}",
        )

    @property
    def denies_when_unreachable(self) -> bool:
        """Whether a host that cannot be asked is treated as forbidding."""
        return self.on_unreachable == ON_UNREACHABLE_DENY


@dataclass(frozen=True, slots=True, kw_only=True)
class CanonicalConfig:
    """Whether ``<link rel="canonical">`` claims are acted on.

    Attributes:
        enabled: Whether an honoured claim enters the crawl. **On by
            default.** The common case — a page naming itself — costs one
            string comparison and does nothing else, so the feature is free
            while nothing is claiming anything interesting, and what it buys
            is reaching the canonical form of a URL that nothing links to
            directly. Off hands ``CrawlerService`` no policy at all and
            reproduces the behaviour that shipped before this milestone,
            where the claim was parsed and recorded and acted on nowhere.

    **One setting, and deliberately only one.** The rule that a claim may
    only affect URLs on the host that made it is a security boundary, not a
    preference, so there is no dial that relaxes it — see
    :class:`~crawler.core.interfaces.CanonicalPolicy` for the threat it
    closes. An option permitting cross-host claims would be an option that
    eventually gets set by somebody who wanted better coverage and did not
    read this far.
    """

    enabled: bool = True


@dataclass(frozen=True, slots=True, kw_only=True)
class RetryConfig:
    """When a failed fetch is attempted again, and how long the wait grows.

    Attributes:
        enabled: Whether failed fetches are retried at all. **On by default.**
            A crawler that permanently loses a URL to a momentary DNS blip is
            not tolerating the ordinary weather of the web, and unlike
            durability or adaptive rates this costs nothing at all while
            nothing is failing. Off reproduces the pre-milestone behaviour
            exactly: a failure is reported and the URL is not requeued.
        max_attempts: Total attempts permitted per URL, the first included.
            ``1`` disables retrying as surely as ``enabled=False`` does, and
            is the honest way to spell "try once" without turning the
            machinery off.
        base_delay_seconds: Backoff before the first retry.
        multiplier: Factor the backoff grows by per attempt. ``1.0`` is a
            constant delay, which is a legitimate choice rather than a
            degenerate one — a host that fails briefly and predictably does
            not need an exponential.
        max_delay_seconds: Ceiling on the backoff, before jitter. Without one
            a fifth attempt against a stubborn host would schedule a wait
            longer than most crawls.
        jitter: Whether the backoff is spread rather than exact. Two nodes
            that failed against the same host at the same instant would
            otherwise return to it at the same instant, having politely
            waited in lockstep. The spread is applied to the upper half of
            the delay only, so jitter can never retry sooner than half the
            computed backoff — a draw near zero would be an immediate retry
            against a host that has just failed, which is the one outcome
            backing off exists to prevent.
        retry_status_codes: Response statuses treated as transient. Anything
            not listed is an answer about the resource and is not retried.

    Raises:
        ConfigurationError: If any bound is inconsistent, or a status code is
            outside the range HTTP defines.
    """

    enabled: bool = True
    max_attempts: int = 3
    base_delay_seconds: float = 1.0
    multiplier: float = 2.0
    max_delay_seconds: float = 60.0
    jitter: bool = True
    retry_status_codes: Sequence[int] = DEFAULT_RETRY_STATUS_CODES

    def __post_init__(self) -> None:
        _require(
            self.max_attempts >= 1,
            f"retry max_attempts must be >= 1, got {self.max_attempts}",
        )
        _require(
            self.base_delay_seconds > 0,
            f"retry base_delay_seconds must be > 0, got {self.base_delay_seconds}",
        )
        _require(
            self.multiplier >= 1,
            "retry multiplier must be >= 1, or the backoff would shrink with each "
            f"attempt, got {self.multiplier}",
        )
        _require(
            self.max_delay_seconds >= self.base_delay_seconds,
            "retry max_delay_seconds must be >= base_delay_seconds "
            f"({self.max_delay_seconds} < {self.base_delay_seconds})",
        )
        for code in self.retry_status_codes:
            _require(
                100 <= code <= 599,
                f"retry status code must be in 100..599, got {code}",
            )
        # Frozen on construction, and deduplicated: membership is all anything
        # asks of it, and a list naming 503 twice would answer identically
        # while looking like it meant something.
        object.__setattr__(
            self, "retry_status_codes", tuple(dict.fromkeys(self.retry_status_codes))
        )

    def retries(self, status_code: int) -> bool:
        """Whether ``status_code`` is one this node treats as transient."""
        return status_code in self.retry_status_codes


@dataclass(frozen=True, slots=True, kw_only=True)
class RateLimiterConfig:
    """Default politeness limits applied per domain.

    Attributes:
        default_requests_per_second: Steady-state request rate per domain.
        burst_capacity: Maximum tokens a domain bucket can accumulate.
        dispatch_lookahead: How many queued candidates the scheduler
            considers per dispatch. One is not enough once dispatch can be
            gated: if the head's domain is rate-limited, an eligible URL
            behind it must still be reachable, or a single busy domain would
            stall the node. Larger values find eligible work more often at a
            linear cost per dispatch, and widen the window inside which
            domain fairness may reorder relative to priority.
        adaptive: Whether rates adapt to what sites actually tolerate. Off
            reverts to the constant policy — every domain crawled at
            ``default_requests_per_second`` forever — which is the behaviour
            that shipped before adaptation and remains the right choice when
            a rate has been agreed with a site rather than discovered.
        minimum_requests_per_second: Floor no domain is taken below, however
            much it throttles. Without it, a site that refuses everything
            would drive its rate towards zero and the domain would stop being
            crawled without anything reporting that it had.
        maximum_requests_per_second: Ceiling no domain is taken above,
            however well it responds. Politeness is a promise about the worst
            case, and a site that happens to be fast has not consented to be
            crawled arbitrarily hard.
        increase_step: Requests per second added by one additive increase.
            Small by design — see ``decrease_multiplier``.
        decrease_multiplier: Factor the rate is multiplied by on congestion,
            in ``(0, 1)``. The asymmetry between this and ``increase_step``
            is the whole of AIMD: probing costs one step and being wrong
            costs a halving, so the rate spends its time just under what the
            site tolerates rather than just over.
        successes_before_increase: Consecutive good responses required before
            the rate rises. One is not enough: a single success after a
            timeout says nothing about whether the rate is sustainable, and
            increasing on it produces a domain that oscillates instead of
            converging.
        latency_threshold_seconds: Response time above which a success stops
            counting towards an increase. A site slowing under load is
            telling you something before it starts refusing, and probing
            harder is the wrong response to it.
    """

    default_requests_per_second: float
    burst_capacity: int
    dispatch_lookahead: int
    adaptive: bool = True
    minimum_requests_per_second: float = 0.1
    maximum_requests_per_second: float = 5.0
    increase_step: float = 0.1
    decrease_multiplier: float = 0.5
    successes_before_increase: int = 5
    latency_threshold_seconds: float = 2.0

    def __post_init__(self) -> None:
        _require(
            self.default_requests_per_second > 0,
            f"default_requests_per_second must be > 0, got {self.default_requests_per_second}",
        )
        _require(
            self.burst_capacity >= 1,
            f"burst_capacity must be >= 1, got {self.burst_capacity}",
        )
        _require(
            self.dispatch_lookahead >= 1,
            f"dispatch_lookahead must be >= 1, got {self.dispatch_lookahead}",
        )
        _require(
            self.minimum_requests_per_second > 0,
            f"minimum_requests_per_second must be > 0, got {self.minimum_requests_per_second}",
        )
        _require(
            self.maximum_requests_per_second >= self.minimum_requests_per_second,
            "maximum_requests_per_second must be >= minimum_requests_per_second "
            f"({self.maximum_requests_per_second} < {self.minimum_requests_per_second})",
        )
        _require(
            self.increase_step > 0,
            f"increase_step must be > 0, got {self.increase_step}",
        )
        _require(
            0 < self.decrease_multiplier < 1,
            "decrease_multiplier must be in (0, 1), or a decrease would not "
            f"decrease, got {self.decrease_multiplier}",
        )
        _require(
            self.successes_before_increase >= 1,
            f"successes_before_increase must be >= 1, got {self.successes_before_increase}",
        )
        _require(
            self.latency_threshold_seconds > 0,
            f"latency_threshold_seconds must be > 0, got {self.latency_threshold_seconds}",
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class ForwardingConfig:
    """Cross-node envelope transport: where to listen, and where peers are.

    Attributes:
        listen_host: Interface the enqueue endpoint binds to. Defaults to
            loopback: a node that accepts work from the cluster should be
            exposed deliberately, not by leaving a default in place.
        listen_port: Port the enqueue endpoint binds to. ``0`` asks the OS
            for a free one, which is what the tests use.
        peers: Node identifier to base URL, for every node this one may
            forward to. Static configuration by design — service discovery is
            a separate concern, and a node that cannot reach a peer should
            fail with "no address configured", not silently guess one.
        connect_timeout_seconds: Budget for establishing a connection to a
            peer.
        total_timeout_seconds: Budget for one whole forwarding attempt. The
            retry budget multiplies this, so it bounds an attempt rather than
            the operation.
        max_connections: Total pooled connections across all peers.
        max_connections_per_host: Pooled connections to any single peer.
        max_envelope_bytes: Largest request body the endpoint accepts. An
            envelope is one URL and its metadata, so this is small by nature;
            anything larger is a bug or an attack, not a big crawl.
        seen_envelope_capacity: How many recently admitted envelope ids the
            receiver retains for duplicate suppression. Bounded on purpose:
            this is transport idempotency, which only has to outlive a
            sender's retry budget.
        max_retry_attempts: Total attempts per envelope, including the first.
            ``1`` disables retrying.
        retry_base_delay_seconds: Delay before the first retry; doubles on
            each subsequent attempt.
        retry_max_delay_seconds: Ceiling applied to the backoff delay.
    """

    listen_host: str
    listen_port: int
    connect_timeout_seconds: float
    total_timeout_seconds: float
    max_connections: int
    max_connections_per_host: int
    max_envelope_bytes: int
    seen_envelope_capacity: int
    max_retry_attempts: int
    retry_base_delay_seconds: float
    retry_max_delay_seconds: float
    peers: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _require(bool(self.listen_host), "forwarding listen_host must not be empty")
        _require(
            0 <= self.listen_port <= 65535,
            f"forwarding listen_port must be in 0..65535, got {self.listen_port}",
        )
        for node_id, base_url in self.peers.items():
            _require(bool(node_id), "forwarding peer node id must not be empty")
            _require(
                base_url.startswith(("http://", "https://")),
                f"forwarding peer {node_id!r} must have an http(s) base url, got {base_url!r}",
            )
        _require(
            self.connect_timeout_seconds > 0,
            f"forwarding connect_timeout_seconds must be > 0, got {self.connect_timeout_seconds}",
        )
        _require(
            self.total_timeout_seconds >= self.connect_timeout_seconds,
            "forwarding total_timeout_seconds must be >= connect_timeout_seconds "
            f"({self.total_timeout_seconds} < {self.connect_timeout_seconds})",
        )
        _require(
            self.max_connections >= 1,
            f"forwarding max_connections must be >= 1, got {self.max_connections}",
        )
        _require(
            1 <= self.max_connections_per_host <= self.max_connections,
            "forwarding max_connections_per_host must be in 1..max_connections "
            f"({self.max_connections_per_host} vs {self.max_connections})",
        )
        _require(
            self.max_envelope_bytes >= 1,
            f"forwarding max_envelope_bytes must be >= 1, got {self.max_envelope_bytes}",
        )
        _require(
            self.seen_envelope_capacity >= 1,
            f"forwarding seen_envelope_capacity must be >= 1, got {self.seen_envelope_capacity}",
        )
        _require(
            self.max_retry_attempts >= 1,
            f"forwarding max_retry_attempts must be >= 1, got {self.max_retry_attempts}",
        )
        _require(
            self.retry_base_delay_seconds > 0,
            f"forwarding retry_base_delay_seconds must be > 0, got {self.retry_base_delay_seconds}",
        )
        _require(
            self.retry_max_delay_seconds >= self.retry_base_delay_seconds,
            "forwarding retry_max_delay_seconds must be >= retry_base_delay_seconds "
            f"({self.retry_max_delay_seconds} < {self.retry_base_delay_seconds})",
        )
        # Wrapped on construction so the section is immutable whatever the
        # loader passed in, matching the models' treatment of mappings.
        object.__setattr__(self, "peers", MappingProxyType(dict(self.peers)))


@dataclass(frozen=True, slots=True, kw_only=True)
class LoggingConfig:
    """Structured-logging settings.

    Attributes:
        level: Root log level name (``DEBUG`` … ``CRITICAL``).
        format: Output encoding for log records.
    """

    level: str
    format: LogFormat

    def __post_init__(self) -> None:
        _require(
            self.level in _VALID_LOG_LEVELS,
            f"log level must be one of {sorted(_VALID_LOG_LEVELS)}, got {self.level!r}",
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class ObservabilityConfig:
    """Where the node serves health, readiness, and metrics.

    A separate endpoint from cross-node forwarding, on a separate port, for a
    separate audience. The enqueue endpoint takes work from peers and belongs
    on a network peers can reach; this one takes polls from an orchestrator
    and a metrics scraper and belongs wherever those live. One port for both
    would force one exposure decision onto two different trust boundaries.

    Attributes:
        enabled: Whether the endpoint is served at all. On by default,
            because a production node that cannot be probed is one an
            orchestrator cannot manage — but a one-shot CLI invocation has no
            use for it, which is why it is a switch rather than an assumption.
        listen_host: Interface to bind. Loopback by default, matching the
            forwarding endpoint: a surface that reports internal state should
            be exposed deliberately rather than by leaving a default in place.
            Containerised deployments generally need ``0.0.0.0`` so the
            orchestrator's probe can reach it.
        listen_port: Port to bind. ``0`` asks the operating system for a free
            one, which is what the tests use.
    """

    enabled: bool = True
    listen_host: str = "127.0.0.1"
    listen_port: int = 9100

    def __post_init__(self) -> None:
        _require(bool(self.listen_host), "observability listen_host must not be empty")
        _require(
            0 <= self.listen_port <= 65535,
            f"observability listen_port must be in 0..65535, got {self.listen_port}",
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class ApplicationConfig:
    """Aggregate of every configuration section the application needs.

    Attributes:
        crawler: Node identity and crawl behaviour.
        heartbeat: Liveness signalling settings.
        failure_detection: When a peer stops counting as available.
        redis: Coordination backend connection settings.
        bloom_filter: Seen-URL filter sizing.
        hash_ring: Consistent-hash ring sizing.
        http: Outbound HTTP client settings.
        frontier: Local frontier sizing and fairness.
        robots: Robots Exclusion Protocol enforcement.
        canonical: Whether canonical URL claims are acted on.
        eventing: Domain-event dispatch and subscribers.
        retry: When a failed fetch is attempted again.
        rate_limiter: Per-domain politeness defaults.
        forwarding: Cross-node envelope transport settings.
        observability: Where health, readiness, and metrics are served.
        logging: Structured-logging settings.
    """

    crawler: CrawlerConfig
    heartbeat: HeartbeatConfig
    failure_detection: FailureDetectionConfig
    redis: RedisConfig
    bloom_filter: BloomFilterConfig
    hash_ring: HashRingConfig
    http: HttpConfig
    frontier: FrontierConfig
    rate_limiter: RateLimiterConfig
    forwarding: ForwardingConfig
    robots: RobotsConfig = field(default_factory=RobotsConfig)
    canonical: CanonicalConfig = field(default_factory=CanonicalConfig)
    eventing: EventingConfig = field(default_factory=EventingConfig)
    retry: RetryConfig = field(default_factory=RetryConfig)
    observability: ObservabilityConfig = field(default_factory=ObservabilityConfig)
    logging: LoggingConfig
