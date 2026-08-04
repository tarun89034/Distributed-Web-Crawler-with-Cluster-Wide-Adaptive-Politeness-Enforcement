"""Exception hierarchy for the crawler.

Import errors from this package, not from the defining module:

    from crawler.core.exceptions import ValidationError
"""

from crawler.core.exceptions.errors import (
    BloomFilterError,
    ConfigurationError,
    CrawlerError,
    FrontierError,
    FrontierFullError,
    HashRingError,
    HeartbeatError,
    NetworkError,
    OwnershipError,
    PersistenceError,
    RateLimiterError,
    ValidationError,
)

__all__ = [
    "BloomFilterError",
    "ConfigurationError",
    "CrawlerError",
    "FrontierError",
    "FrontierFullError",
    "HashRingError",
    "HeartbeatError",
    "NetworkError",
    "OwnershipError",
    "PersistenceError",
    "RateLimiterError",
    "ValidationError",
]
