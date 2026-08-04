"""Immutable configuration dataclasses.

Each section validates its own invariants in ``__post_init__``, so an
``ApplicationConfig`` that exists is guaranteed to be internally consistent.
Values are primitives by design: conversion into domain value objects (for
example ``NodeID``) happens at the composition root, keeping configuration
independent of the domain model.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import MappingProxyType

from crawler.core.exceptions import ConfigurationError

_VALID_LOG_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"})

# Guards against a typo turning into gigabytes of ring entries.
_MAX_VIRTUAL_NODES_PER_NODE = 65_536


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
    """

    node_id: str
    max_depth: int
    max_concurrent_fetches: int
    user_agent: str
    request_timeout_seconds: float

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


@dataclass(frozen=True, slots=True, kw_only=True)
class HeartbeatConfig:
    """Liveness signalling settings.

    Attributes:
        interval_seconds: How often each node emits a heartbeat.
        liveness_timeout_seconds: Silence duration after which a node is
            declared dead; must exceed the interval.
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
    """

    max_size: int
    aging_interval_cycles: int

    def __post_init__(self) -> None:
        _require(self.max_size >= 1, f"frontier max_size must be >= 1, got {self.max_size}")
        _require(
            self.aging_interval_cycles >= 1,
            f"frontier aging_interval_cycles must be >= 1, got {self.aging_interval_cycles}",
        )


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
    """

    default_requests_per_second: float
    burst_capacity: int
    dispatch_lookahead: int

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
class ApplicationConfig:
    """Aggregate of every configuration section the application needs.

    Attributes:
        crawler: Node identity and crawl behaviour.
        heartbeat: Liveness signalling settings.
        redis: Coordination backend connection settings.
        bloom_filter: Seen-URL filter sizing.
        hash_ring: Consistent-hash ring sizing.
        http: Outbound HTTP client settings.
        frontier: Local frontier sizing and fairness.
        rate_limiter: Per-domain politeness defaults.
        forwarding: Cross-node envelope transport settings.
        logging: Structured-logging settings.
    """

    crawler: CrawlerConfig
    heartbeat: HeartbeatConfig
    redis: RedisConfig
    bloom_filter: BloomFilterConfig
    hash_ring: HashRingConfig
    http: HttpConfig
    frontier: FrontierConfig
    rate_limiter: RateLimiterConfig
    forwarding: ForwardingConfig
    logging: LoggingConfig
