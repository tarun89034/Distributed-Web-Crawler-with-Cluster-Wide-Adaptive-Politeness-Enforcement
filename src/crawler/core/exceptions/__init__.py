"""Exception hierarchy for the crawler.

Import errors from this package, not from the defining module:

    from crawler.core.exceptions import ValidationError
"""

from crawler.core.exceptions.errors import (
    BlockedAddressError,
    BloomFilterError,
    ConfigurationError,
    CrawlerError,
    EnvelopeFormatError,
    EnvelopeRejectedError,
    FetchTimeoutError,
    ForwardingError,
    ForwardingTimeoutError,
    ForwardingUnavailableError,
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
    "BlockedAddressError",
    "BloomFilterError",
    "ConfigurationError",
    "CrawlerError",
    "EnvelopeFormatError",
    "EnvelopeRejectedError",
    "FetchTimeoutError",
    "ForwardingError",
    "ForwardingTimeoutError",
    "ForwardingUnavailableError",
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
