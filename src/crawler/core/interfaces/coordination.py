"""Coordination ports: hash ring, ownership resolution, scheduling, status."""

from collections.abc import Iterable, Sequence
from typing import Protocol

from crawler.core.models import NodeInfo, QueueEntry, VirtualNode
from crawler.core.value_objects import DomainName, NodeID


class HashRing(Protocol):
    """Consistent-hash ring mapping domains onto nodes.

    Implementations place each physical node at many ring positions and
    resolve a domain to the first node at or clockwise-after the domain's own
    position.
    """

    @property
    def virtual_nodes_per_node(self) -> int:
        """Number of ring positions each physical node occupies."""
        ...

    def add_node(self, node_id: NodeID) -> None:
        """Insert ``node_id`` into the ring.

        Idempotent: re-adding a node already on the ring leaves it unchanged.
        """
        ...

    def remove_node(self, node_id: NodeID) -> None:
        """Remove ``node_id`` from the ring.

        Idempotent: removing an absent node leaves the ring unchanged.
        """
        ...

    def get_owner(self, domain: DomainName) -> NodeID:
        """Return the node responsible for ``domain``.

        Raises:
            HashRingError: If the ring contains no nodes.
        """
        ...

    def contains(self, node_id: NodeID) -> bool:
        """Return whether ``node_id`` is currently on the ring."""
        ...

    def size(self) -> int:
        """Return the number of physical nodes on the ring."""
        ...

    def clear(self) -> None:
        """Remove every node from the ring."""
        ...

    def nodes(self) -> Sequence[NodeID]:
        """Return every physical node on the ring, ordered by identifier."""
        ...

    def virtual_nodes(self) -> Sequence[VirtualNode]:
        """Return every virtual node, in ring order."""
        ...


class OwnershipResolver(Protocol):
    """Answers domain-ownership questions against a hash ring."""

    def resolve(self, domain: DomainName) -> NodeID:
        """Return the node that owns ``domain``.

        Raises:
            HashRingError: If the ring contains no nodes.
        """
        ...

    def is_owned_by(self, domain: DomainName, node_id: NodeID) -> bool:
        """Return whether ``node_id`` owns ``domain``.

        Raises:
            HashRingError: If the ring contains no nodes.
        """
        ...

    def filter_owned(self, node_id: NodeID, domains: Iterable[DomainName]) -> Sequence[DomainName]:
        """Return the subset of ``domains`` owned by ``node_id``.

        Raises:
            HashRingError: If the ring contains no nodes.
        """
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
