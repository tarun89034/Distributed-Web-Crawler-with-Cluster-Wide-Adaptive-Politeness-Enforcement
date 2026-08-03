"""Coordination ports: hash ring, scheduling, and status reporting."""

from collections.abc import Sequence
from typing import Protocol

from crawler.core.models import NodeInfo, QueueEntry
from crawler.core.value_objects import DomainName, NodeID


class HashRing(Protocol):
    """Consistent-hash ring mapping domains onto nodes."""

    def add_node(self, node_id: NodeID) -> None:
        """Insert ``node_id`` into the ring."""
        ...

    def remove_node(self, node_id: NodeID) -> None:
        """Remove ``node_id`` from the ring."""
        ...

    def owner_of(self, domain: DomainName) -> NodeID:
        """Return the node responsible for ``domain``.

        Raises:
            HashRingError: If the ring contains no nodes.
        """
        ...

    def nodes(self) -> Sequence[NodeID]:
        """Return every node currently in the ring."""
        ...


class Scheduler(Protocol):
    """Decides when queued entries become eligible for fetching."""

    async def schedule(self, entry: QueueEntry) -> None:
        """Accept ``entry`` for future dispatch."""
        ...

    async def next_ready(self) -> QueueEntry | None:
        """Return the next entry whose domain is ready, or ``None`` if none is."""
        ...


class StatusReporter(Protocol):
    """Publishes node status for monitoring surfaces."""

    async def report(self, node: NodeInfo) -> None:
        """Publish the current status of ``node``."""
        ...
