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


class CrawlPriority(IntEnum):
    """Scheduling priority of a frontier entry; lower values dequeue first."""

    HIGH = 0
    NORMAL = 1
    LOW = 2
