"""Exception types raised by first-party crawler code.

Every error the crawler raises deliberately derives from :class:`CrawlerError`,
so a single ``except CrawlerError`` at a process boundary captures all expected
failures while genuine bugs (``TypeError``, ``KeyError``, …) still surface.
"""


class CrawlerError(Exception):
    """Base class for every error raised deliberately by the crawler."""

    def __init__(self, message: str) -> None:
        super().__init__(message)
        self.message = message


class ConfigurationError(CrawlerError):
    """Raised when configuration is missing, malformed, or inconsistent."""


class ValidationError(CrawlerError):
    """Raised when a value object rejects an invalid value."""


class OwnershipError(CrawlerError):
    """Raised when a domain-ownership operation cannot be honoured."""


class HeartbeatError(CrawlerError):
    """Raised when heartbeat recording or liveness evaluation fails."""


class PersistenceError(CrawlerError):
    """Raised when a repository adapter fails to read or write state."""


class NetworkError(CrawlerError):
    """Raised when a network operation (fetching, connections) fails."""


class FetchTimeoutError(NetworkError):
    """Raised when a fetch exceeds its connect, read, or total budget."""


class TooManyRedirectsError(NetworkError):
    """Raised when a fetch exceeds the configured redirect limit.

    Distinct from a generic network failure: the server answered every
    time, it just never stopped redirecting.
    """


class ResponseTooLargeError(NetworkError):
    """Raised when a response body exceeds the configured size cap.

    The body is abandoned mid-stream rather than buffered to completion, so
    a hostile or misconfigured server cannot exhaust memory.
    """


class HashRingError(CrawlerError):
    """Raised when the consistent-hash ring cannot answer a query."""


class BloomFilterError(CrawlerError):
    """Raised when the Bloom filter cannot be queried or updated."""


class RateLimiterError(CrawlerError):
    """Raised when per-domain rate limiting cannot be evaluated."""


class FrontierError(CrawlerError):
    """Raised when a frontier operation cannot be completed."""


class FrontierFullError(FrontierError):
    """Raised when the frontier is at capacity and cannot accept a URL.

    Backpressure is signalled, never absorbed: a full frontier raises so the
    caller decides what to do. Silently dropping the URL would lose crawl
    coverage with no trace of what went missing.
    """
