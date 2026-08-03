"""The :class:`OwnershipService`."""

from collections.abc import Iterable, Sequence

from crawler.core.interfaces import HashRing, OwnershipResolver
from crawler.core.logging import get_logger
from crawler.core.models import RingSnapshot
from crawler.core.value_objects import DomainName, NodeID

_logger = get_logger(__name__)


class OwnershipService:
    """Application-level API for cluster membership and domain ownership.

    Ownership is *computed*, never stored: given the same membership, every
    node derives the same assignment independently, so no coordination round
    trip is needed to answer "who owns this domain?".

    Both collaborators are expected to be backed by the same ring instance —
    ``resolver`` wraps the ring passed as ``hash_ring`` — so registration
    changes are immediately visible to resolution. The composition root
    guarantees this.
    """

    def __init__(self, hash_ring: HashRing, resolver: OwnershipResolver) -> None:
        self._hash_ring = hash_ring
        self._resolver = resolver

    def register_node(self, node_id: NodeID) -> None:
        """Add ``node_id`` to the ring, taking over its share of domains.

        Idempotent, so a node re-announcing itself is harmless.
        """
        self._hash_ring.add_node(node_id)
        _logger.info(
            "node registered",
            extra={"node_id": node_id.value, "cluster_size": self._hash_ring.size()},
        )

    def unregister_node(self, node_id: NodeID) -> None:
        """Remove ``node_id`` from the ring, redistributing its domains.

        Idempotent, so removing an already-absent node is harmless.
        """
        self._hash_ring.remove_node(node_id)
        _logger.info(
            "node unregistered",
            extra={"node_id": node_id.value, "cluster_size": self._hash_ring.size()},
        )

    def owner_for(self, domain: DomainName) -> NodeID:
        """Return the node that owns ``domain``.

        Raises:
            HashRingError: If no nodes are registered.
        """
        return self._resolver.resolve(domain)

    def owned_domains(
        self, node_id: NodeID, candidates: Iterable[DomainName]
    ) -> Sequence[DomainName]:
        """Return the subset of ``candidates`` owned by ``node_id``.

        Candidates are supplied by the caller rather than enumerated from
        storage: ownership is a pure function of the ring, and this milestone
        has no persistence layer to enumerate from.

        Raises:
            HashRingError: If no nodes are registered.
        """
        return self._resolver.filter_owned(node_id, candidates)

    def ring_snapshot(self) -> RingSnapshot:
        """Return an immutable view of current ring state, for diagnostics."""
        return RingSnapshot(
            nodes=tuple(self._hash_ring.nodes()),
            virtual_nodes=tuple(self._hash_ring.virtual_nodes()),
            virtual_nodes_per_node=self._hash_ring.virtual_nodes_per_node,
        )
