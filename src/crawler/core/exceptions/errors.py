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


class BlockedAddressError(NetworkError):
    """Raised when a request would reach an address the crawler must not.

    Loopback, private, link-local, multicast, unspecified, and unique-local
    addresses are refused by default. The crawl frontier is filled from
    attacker-influenced page content, so without this a single published link
    turns the crawler into a proxy onto the network it runs in — reaching a
    cloud metadata endpoint, a sibling container, or its own coordination
    store.

    A ``NetworkError`` because it ends a fetch, and **permanent** rather than
    transient: the address a name resolves to is not a statement about this
    moment, and retrying it would spend the whole budget reaching the same
    refusal.
    """


class ForwardingError(NetworkError):
    """Raised when an envelope could not be handed to its owning node.

    A subclass of :class:`NetworkError` because that is what the failure is:
    forwarding is one node talking to another over the network, and callers
    that already handle network trouble should not need a second clause.
    """


class ForwardingUnavailableError(ForwardingError):
    """Raised when the destination node could not be reached *this time*.

    Transient by definition — a refused connection, a timeout, a ``503``
    while the receiver's frontier is full. This is the only forwarding
    failure the client retries, so the distinction is load-bearing rather
    than descriptive.
    """


class ForwardingTimeoutError(ForwardingUnavailableError):
    """Raised when forwarding exceeds its connect or total budget.

    Notably ambiguous, and deliberately still retryable: a timeout cannot
    distinguish "never arrived" from "arrived, acknowledgement lost". The
    receiver's envelope-id check is what makes retrying it safe.
    """


class EnvelopeRejectedError(ForwardingError):
    """Raised when the destination refused an envelope permanently.

    A malformed payload, an unknown schema version, or an envelope addressed
    to a different node. Retrying cannot change any of those answers, so this
    is never retried — the send fails immediately and loudly.
    """


class EnvelopeFormatError(ForwardingError):
    """Raised when an envelope cannot be encoded or decoded.

    Raised by the serializer on both sides of the wire: locally when a value
    cannot be represented, and on arrival when a payload is not a valid
    envelope. Permanent, like :class:`EnvelopeRejectedError`, but distinct
    from it — this one is a fault in the bytes, not a verdict from a peer.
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
