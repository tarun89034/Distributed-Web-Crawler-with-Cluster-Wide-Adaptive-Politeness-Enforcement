"""Production configuration system.

Configuration is expressed as immutable, self-validating dataclasses
(:mod:`~crawler.core.config.schema`), populated from a pluggable raw source
(:mod:`~crawler.core.config.source`) by a typed loader
(:mod:`~crawler.core.config.loader`). ``EnvironmentConfigSource`` is the only
place in the codebase that touches ``os.environ``.
"""

from crawler.core.config.loader import ConfigLoader
from crawler.core.config.schema import (
    DEFAULT_RETRY_STATUS_CODES,
    ON_UNREACHABLE_ALLOW,
    ON_UNREACHABLE_DENY,
    ApplicationConfig,
    BloomFilterConfig,
    CanonicalConfig,
    CrawlerConfig,
    EventingConfig,
    FailureDetectionConfig,
    ForwardingConfig,
    FrontierConfig,
    HashRingConfig,
    HeartbeatConfig,
    HttpConfig,
    LogFormat,
    LoggingConfig,
    ObservabilityConfig,
    RateLimiterConfig,
    RedisConfig,
    RetryConfig,
    RobotsConfig,
)
from crawler.core.config.source import ConfigSource, EnvironmentConfigSource, MappingConfigSource

__all__ = [
    "DEFAULT_RETRY_STATUS_CODES",
    "ON_UNREACHABLE_ALLOW",
    "ON_UNREACHABLE_DENY",
    "ApplicationConfig",
    "BloomFilterConfig",
    "CanonicalConfig",
    "ConfigLoader",
    "ConfigSource",
    "CrawlerConfig",
    "EnvironmentConfigSource",
    "EventingConfig",
    "FailureDetectionConfig",
    "ForwardingConfig",
    "FrontierConfig",
    "HashRingConfig",
    "HeartbeatConfig",
    "HttpConfig",
    "LogFormat",
    "LoggingConfig",
    "MappingConfigSource",
    "ObservabilityConfig",
    "RateLimiterConfig",
    "RedisConfig",
    "RetryConfig",
    "RobotsConfig",
]
