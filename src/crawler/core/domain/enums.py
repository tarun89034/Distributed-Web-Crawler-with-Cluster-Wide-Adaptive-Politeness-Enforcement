"""Enumerations forming the crawler's domain vocabulary."""

from enum import IntEnum, StrEnum


class NodeStatus(StrEnum):
    """Lifecycle state of a crawler node as seen by the cluster.

    A node is ``ACTIVE`` while heartbeats arrive on time, ``SUSPECTED`` once
    a heartbeat is overdue, and ``DEAD`` after the liveness timeout expires —
    at which point its domains are redistributed.
    """

    ACTIVE = "active"
    SUSPECTED = "suspected"
    DEAD = "dead"


class RateOutcome(StrEnum):
    """What a completed request implies about a domain's tolerable rate.

    These are the signals a rate policy can act on, distinguished by what
    they say about *load* rather than by HTTP status alone. A ``404`` and a
    ``200`` are both evidence the site is coping; a ``503`` and a timeout are
    both evidence it is not.
    """

    #: The request completed and the site coped. Evidence the rate is safe.
    SUCCESS = "success"

    #: The site explicitly asked for less traffic (``429``, ``Retry-After``).
    #: The strongest signal available, because it is not inferred.
    THROTTLED = "throttled"

    #: The site failed under load (``5xx``). Evidence the rate is too high.
    SERVER_ERROR = "server-error"

    #: The request timed out — congestion, indistinguishable from overload
    #: from the client's side, and treated as a load signal.
    TIMEOUT = "timeout"

    #: The request was refused for reasons unrelated to load (``404``,
    #: ``403``). Carries no rate information and must not drive a change.
    CLIENT_ERROR = "client-error"


class CrawlPriority(IntEnum):
    """Scheduling priority of a frontier entry; lower values dequeue first."""

    HIGH = 0
    NORMAL = 1
    LOW = 2
