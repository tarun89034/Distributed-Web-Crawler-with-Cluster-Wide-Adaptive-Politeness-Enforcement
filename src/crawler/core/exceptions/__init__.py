"""Exception hierarchy for the crawler.

Import errors from this package, not from the defining module:

    from crawler.core.exceptions import ValidationError
"""

from crawler.core.exceptions.errors import (
    BloomFilterError,
    ConfigurationError,
    CrawlerError,
    FetchTimeoutError,
    FrontierError,
    FrontierFullError,
    HashRingError,
    HeartbeatError,
    NetworkError,
    OwnershipError,
    PersistenceError,
    RateLimiterError,
    ResponseTooLargeError,
    TooManyRedirectsError,
    ValidationError,
)

__all__ = [
    "BloomFilterError",
    "ConfigurationError",
    "CrawlerError",
    "FetchTimeoutError",
    "FrontierError",
    "FrontierFullError",
    "HashRingError",
    "HeartbeatError",
    "NetworkError",
    "OwnershipError",
    "PersistenceError",
    "RateLimiterError",
    "ResponseTooLargeError",
    "TooManyRedirectsError",
    "ValidationError",
]
