"""Typed configuration loading.

:class:`ConfigLoader` maps ``CRAWLER_*`` keys from a :class:`ConfigSource`
onto the immutable schema dataclasses, applying defaults and converting types.
Parse failures and invariant violations both surface as
:class:`~crawler.core.exceptions.ConfigurationError`.
"""

from collections.abc import Callable, Mapping

from crawler.core.config.schema import (
    ApplicationConfig,
    BloomFilterConfig,
    CrawlerConfig,
    ForwardingConfig,
    FrontierConfig,
    HashRingConfig,
    HeartbeatConfig,
    HttpConfig,
    LogFormat,
    LoggingConfig,
    RateLimiterConfig,
    RedisConfig,
)
from crawler.core.config.source import ConfigSource
from crawler.core.exceptions import ConfigurationError


class ConfigLoader:
    """Builds a validated :class:`ApplicationConfig` from a raw source.

    Structurally satisfies the ``ConfigurationProvider`` port defined in
    :mod:`crawler.core.interfaces`.
    """

    def __init__(self, source: ConfigSource) -> None:
        self._source = source

    def load(self) -> ApplicationConfig:
        """Load, convert, and validate every configuration section."""
        return ApplicationConfig(
            crawler=self._load_crawler(),
            heartbeat=self._load_heartbeat(),
            redis=self._load_redis(),
            bloom_filter=self._load_bloom_filter(),
            hash_ring=self._load_hash_ring(),
            http=self._load_http(),
            frontier=self._load_frontier(),
            rate_limiter=self._load_rate_limiter(),
            forwarding=self._load_forwarding(),
            logging=self._load_logging(),
        )

    def _load_crawler(self) -> CrawlerConfig:
        return CrawlerConfig(
            node_id=self._get("CRAWLER_NODE_ID", "node-local", str),
            max_depth=self._get("CRAWLER_MAX_DEPTH", 6, int),
            max_concurrent_fetches=self._get("CRAWLER_MAX_CONCURRENT_FETCHES", 32, int),
            user_agent=self._get("CRAWLER_USER_AGENT", "DistributedCrawler/1.0", str),
            request_timeout_seconds=self._get("CRAWLER_REQUEST_TIMEOUT_SECONDS", 30.0, float),
        )

    def _load_heartbeat(self) -> HeartbeatConfig:
        return HeartbeatConfig(
            interval_seconds=self._get("CRAWLER_HEARTBEAT_INTERVAL_SECONDS", 5.0, float),
            liveness_timeout_seconds=self._get(
                "CRAWLER_HEARTBEAT_LIVENESS_TIMEOUT_SECONDS", 15.0, float
            ),
            ttl_seconds=self._get("CRAWLER_HEARTBEAT_TTL_SECONDS", 30.0, float),
            monitor_interval_seconds=self._get(
                "CRAWLER_HEARTBEAT_MONITOR_INTERVAL_SECONDS", 10.0, float
            ),
        )

    def _load_redis(self) -> RedisConfig:
        return RedisConfig(
            host=self._get("CRAWLER_REDIS_HOST", "localhost", str),
            port=self._get("CRAWLER_REDIS_PORT", 6379, int),
            db=self._get("CRAWLER_REDIS_DB", 0, int),
            password=self._source.get("CRAWLER_REDIS_PASSWORD"),
            connection_timeout_seconds=self._get(
                "CRAWLER_REDIS_CONNECTION_TIMEOUT_SECONDS", 5.0, float
            ),
            max_connections=self._get("CRAWLER_REDIS_MAX_CONNECTIONS", 32, int),
            max_retry_attempts=self._get("CRAWLER_REDIS_MAX_RETRY_ATTEMPTS", 3, int),
            retry_base_delay_seconds=self._get(
                "CRAWLER_REDIS_RETRY_BASE_DELAY_SECONDS", 0.05, float
            ),
            retry_max_delay_seconds=self._get("CRAWLER_REDIS_RETRY_MAX_DELAY_SECONDS", 1.0, float),
        )

    def _load_bloom_filter(self) -> BloomFilterConfig:
        return BloomFilterConfig(
            key=self._get("CRAWLER_BLOOM_KEY", "crawler:seen-urls", str),
            expected_items=self._get("CRAWLER_BLOOM_EXPECTED_ITEMS", 10_000_000, int),
            false_positive_rate=self._get("CRAWLER_BLOOM_FALSE_POSITIVE_RATE", 0.001, float),
        )

    def _load_hash_ring(self) -> HashRingConfig:
        return HashRingConfig(
            virtual_nodes_per_node=self._get("CRAWLER_HASH_RING_VIRTUAL_NODES", 128, int),
        )

    def _load_http(self) -> HttpConfig:
        return HttpConfig(
            connect_timeout_seconds=self._get("CRAWLER_HTTP_CONNECT_TIMEOUT_SECONDS", 10.0, float),
            read_timeout_seconds=self._get("CRAWLER_HTTP_READ_TIMEOUT_SECONDS", 30.0, float),
            total_timeout_seconds=self._get("CRAWLER_HTTP_TOTAL_TIMEOUT_SECONDS", 60.0, float),
            max_redirects=self._get("CRAWLER_HTTP_MAX_REDIRECTS", 10, int),
            max_connections=self._get("CRAWLER_HTTP_MAX_CONNECTIONS", 100, int),
            max_connections_per_host=self._get("CRAWLER_HTTP_MAX_CONNECTIONS_PER_HOST", 8, int),
            max_response_bytes=self._get("CRAWLER_HTTP_MAX_RESPONSE_BYTES", 10 * 1024 * 1024, int),
            accept=self._get(
                "CRAWLER_HTTP_ACCEPT",
                "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                str,
            ),
            accept_language=self._get("CRAWLER_HTTP_ACCEPT_LANGUAGE", "en", str),
        )

    def _load_frontier(self) -> FrontierConfig:
        return FrontierConfig(
            max_size=self._get("CRAWLER_FRONTIER_MAX_SIZE", 100_000, int),
            aging_interval_cycles=self._get("CRAWLER_FRONTIER_AGING_INTERVAL", 100, int),
        )

    def _load_rate_limiter(self) -> RateLimiterConfig:
        return RateLimiterConfig(
            default_requests_per_second=self._get("CRAWLER_RATE_DEFAULT_RPS", 1.0, float),
            burst_capacity=self._get("CRAWLER_RATE_BURST_CAPACITY", 5, int),
            dispatch_lookahead=self._get("CRAWLER_RATE_DISPATCH_LOOKAHEAD", 32, int),
        )

    def _load_forwarding(self) -> ForwardingConfig:
        return ForwardingConfig(
            listen_host=self._get("CRAWLER_FORWARDING_LISTEN_HOST", "127.0.0.1", str),
            listen_port=self._get("CRAWLER_FORWARDING_LISTEN_PORT", 8900, int),
            peers=self._get("CRAWLER_FORWARDING_PEERS", {}, _parse_peers),
            connect_timeout_seconds=self._get(
                "CRAWLER_FORWARDING_CONNECT_TIMEOUT_SECONDS", 2.0, float
            ),
            total_timeout_seconds=self._get(
                "CRAWLER_FORWARDING_TOTAL_TIMEOUT_SECONDS", 10.0, float
            ),
            max_connections=self._get("CRAWLER_FORWARDING_MAX_CONNECTIONS", 64, int),
            max_connections_per_host=self._get(
                "CRAWLER_FORWARDING_MAX_CONNECTIONS_PER_HOST", 16, int
            ),
            max_envelope_bytes=self._get("CRAWLER_FORWARDING_MAX_ENVELOPE_BYTES", 64 * 1024, int),
            seen_envelope_capacity=self._get("CRAWLER_FORWARDING_SEEN_CAPACITY", 10_000, int),
            max_retry_attempts=self._get("CRAWLER_FORWARDING_MAX_RETRY_ATTEMPTS", 3, int),
            retry_base_delay_seconds=self._get(
                "CRAWLER_FORWARDING_RETRY_BASE_DELAY_SECONDS", 0.05, float
            ),
            retry_max_delay_seconds=self._get(
                "CRAWLER_FORWARDING_RETRY_MAX_DELAY_SECONDS", 1.0, float
            ),
        )

    def _load_logging(self) -> LoggingConfig:
        return LoggingConfig(
            level=self._get("CRAWLER_LOG_LEVEL", "INFO", str).upper(),
            format=self._get("CRAWLER_LOG_FORMAT", LogFormat.JSON, _parse_log_format),
        )

    def _get[T](self, key: str, default: T, parse: Callable[[str], T]) -> T:
        """Return the parsed value for ``key``, or ``default`` when unset.

        Raises:
            ConfigurationError: If the raw value cannot be parsed.
        """
        raw = self._source.get(key)
        if raw is None:
            return default
        try:
            return parse(raw)
        except ValueError as exc:
            raise ConfigurationError(f"invalid value for {key}: {raw!r} ({exc})") from exc


def _parse_log_format(raw: str) -> LogFormat:
    return LogFormat(raw.lower())


def _parse_peers(raw: str) -> Mapping[str, str]:
    """Return the ``node=url,node=url`` peer list encoded in ``raw``.

    A flat string rather than a file path or JSON document: peers are a
    handful of addresses, and keeping them an environment variable means the
    whole configuration of a node stays in one place.

    Raises:
        ValueError: If an entry is not ``node=url``, or a node is listed
            twice with different addresses. Surfaces as
            :class:`ConfigurationError` through :meth:`ConfigLoader._get`.
    """
    peers: dict[str, str] = {}
    for item in raw.split(","):
        entry = item.strip()
        if not entry:
            continue
        node_id, separator, base_url = entry.partition("=")
        if not separator or not node_id.strip() or not base_url.strip():
            raise ValueError(f"expected 'node-id=base-url' entries, got {entry!r}")
        node_id, base_url = node_id.strip(), base_url.strip().rstrip("/")
        previous = peers.get(node_id)
        if previous is not None and previous != base_url:
            raise ValueError(f"node {node_id!r} listed twice with different addresses")
        peers[node_id] = base_url
    return peers
