"""Translation of transport failures into the crawler's own hierarchy.

No ``aiohttp`` exception is allowed past this package, and no HTTP status
code either. Application code catches
:class:`~crawler.core.exceptions.ForwardingError` and never learns that the
transport speaks HTTP — which is what makes the ``ForwardingTransport`` port
genuinely swappable, exactly as the Redis and fetching layers do it.

The split that matters here is **transient versus permanent**, because it is
the split the retry loop acts on. It is expressed in the exception type
rather than in a predicate over status codes, so a caller cannot forget to
consult the predicate.
"""

from typing import Final

import aiohttp

from crawler.core.exceptions import (
    EnvelopeRejectedError,
    ForwardingError,
    ForwardingTimeoutError,
    ForwardingUnavailableError,
)

#: Statuses that mean "not now" rather than "not ever". A receiver whose
#: frontier is full answers 503; one that is restarting answers 502 or 504;
#: one applying its own backpressure answers 429. Every one of them can
#: succeed on a later attempt, so every one of them is retried.
RETRYABLE_STATUSES: Final = frozenset({408, 425, 429, 500, 502, 503, 504})

#: Statuses the sender must never retry, named explicitly because the
#: distinction is easy to get wrong. ``400`` means the payload will not parse,
#: ``404`` means the peer has no enqueue endpoint, and ``409`` means the
#: envelope was addressed to a node this peer is not. Repeating the request
#: cannot change any of those answers, so retrying only delays the error and
#: wastes the receiver's capacity while doing it.
NON_RETRYABLE_STATUSES: Final = frozenset({400, 404, 409})


def is_transient(error: BaseException) -> bool:
    """Return whether ``error`` is a transport failure worth retrying."""
    return isinstance(error, ForwardingUnavailableError)


def error_for_status(status: int, node: str, detail: str) -> ForwardingError:
    """Return the error describing a non-success response from ``node``.

    Args:
        status: The HTTP status the peer answered with.
        node: The destination node, named in the message so a log line says
            which peer refused rather than only that one did.
        detail: Body excerpt or reason phrase, for diagnosis.

    Returns:
        A retryable :class:`ForwardingUnavailableError` for statuses that can
        succeed later, and a permanent :class:`EnvelopeRejectedError` for
        every other non-success status. Anything unrecognised is treated as
        permanent: retrying a status the crawler does not understand is a
        guess, and the safe guess is to stop and say so.
    """
    if status in RETRYABLE_STATUSES:
        return ForwardingUnavailableError(
            f"node {node} could not accept the envelope right now (HTTP {status}): {detail}"
        )
    return EnvelopeRejectedError(f"node {node} rejected the envelope (HTTP {status}): {detail}")


def translate(error: Exception, node: str) -> ForwardingError:
    """Return the :class:`ForwardingError` describing a client-side failure.

    Every failure reaching here is transient: the request did not complete,
    which says nothing about whether it *could*. A refused connection is a
    peer that has not started yet; a timeout is a peer that is merely slow.

    :class:`asyncio.CancelledError` never reaches this function. It inherits
    from ``BaseException`` and the callers name concrete client errors, so a
    cancelled forward unwinds rather than being logged and swallowed.
    """
    if isinstance(error, TimeoutError):
        # aiohttp raises the builtin TimeoutError for every timeout it owns.
        return ForwardingTimeoutError(f"forwarding to node {node} timed out")
    if isinstance(error, aiohttp.ClientError):
        return ForwardingUnavailableError(
            f"forwarding to node {node} failed: {type(error).__name__}: {error}"
        )
    return ForwardingUnavailableError(  # pragma: no cover - defensive
        f"forwarding to node {node} failed unexpectedly: {type(error).__name__}: {error}"
    )
