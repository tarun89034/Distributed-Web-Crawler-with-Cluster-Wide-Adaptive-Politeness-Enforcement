"""Production configuration system.

Configuration is expressed as immutable, self-validating dataclasses
(:mod:`~crawler.core.config.schema`), populated from a pluggable raw source
(:mod:`~crawler.core.config.source`) by a typed loader
(:mod:`~crawler.core.config.loader`). ``EnvironmentConfigSource`` is the only
place in the codebase that touches ``os.environ``.
"""

from crawler.core.config.loader import ConfigLoader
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
from crawler.core.config.source import ConfigSource, EnvironmentConfigSource, MappingConfigSource

__all__ = [
    "ApplicationConfig",
    "BloomFilterConfig",
    "ConfigLoader",
    "ConfigSource",
    "CrawlerConfig",
    "EnvironmentConfigSource",
    "ForwardingConfig",
    "FrontierConfig",
    "HashRingConfig",
    "HeartbeatConfig",
    "HttpConfig",
    "LogFormat",
    "LoggingConfig",
    "MappingConfigSource",
    "RateLimiterConfig",
    "RedisConfig",
]
