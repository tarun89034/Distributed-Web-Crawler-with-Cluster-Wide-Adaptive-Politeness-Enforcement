"""Consistent-hash ring implementation.

Implements the :class:`~crawler.core.interfaces.HashRing` port. See
``docs/Architecture.md`` for the rationale behind consistent hashing and the
choice of virtual nodes.
"""

import bisect
from collections.abc import Sequence
from typing import Final, final

from crawler.core.exceptions import HashRingError
from crawler.core.logging import get_logger
from crawler.core.models import RingSnapshot, VirtualNode
from crawler.core.value_objects import DomainName, NodeID
from crawler.infrastructure.hashing.hash_function import HashFunction, Sha256HashFunction

DEFAULT_VIRTUAL_NODES_PER_NODE: Final = 128

_logger = get_logger(__name__)

type _EntryKey = tuple[int, str, int]

# Sentinel components used to build a lookup key that sorts below every real
# entry sharing a position: NodeID forbids the empty string, and VirtualNode
# forbids a negative index.
_LOWEST_NODE_ID: Final = ""
_LOWEST_VIRTUAL_INDEX: Final = -1


def _entry_key(virtual_node: VirtualNode) -> _EntryKey:
    """Return the total-order sort key of ``virtual_node``.

    Ordering by position alone is only a partial order — two virtual nodes
    can land on the same position. Extending the key with
    ``(node_id, virtual_index)`` makes the order total and therefore
    independent of insertion sequence, which is what keeps ownership
    reproducible across nodes.
    """
    return (virtual_node.hash_position, virtual_node.node_id.value, virtual_node.virtual_index)


@final
class ConsistentHashRing:
    """Maps domains to nodes with minimal reassignment under membership change.

    Each physical node is replicated across ``virtual_nodes_per_node`` ring
    positions. A domain is owned by the first virtual node at or
    clockwise-after the domain's own position, wrapping past the end of the
    ring back to the start.

    Virtual nodes are held in a single list sorted by :func:`_entry_key`, so
    lookups are a ``bisect`` binary search in O(log(N·V)) — never a linear
    scan. Positions are deliberately *not* used as dictionary keys: that
    would silently drop one of two virtual nodes sharing a position. Storing
    entries in a sorted list preserves every replica, and the tie-break by
    ``(node_id, virtual_index)`` makes the winner among colliding entries
    deterministic rather than insertion-order dependent.

    This class is not thread-safe; the crawler drives it from a single
    asyncio event loop.
    """

    __slots__ = ("_entries", "_hash_function", "_node_ids", "_virtual_nodes_per_node")

    def __init__(
        self,
        *,
        virtual_nodes_per_node: int = DEFAULT_VIRTUAL_NODES_PER_NODE,
        hash_function: HashFunction | None = None,
    ) -> None:
        """Initialise an empty ring.

        Args:
            virtual_nodes_per_node: Ring positions per physical node.
            hash_function: Placement function; defaults to
                :class:`Sha256HashFunction`.

        Raises:
            HashRingError: If ``virtual_nodes_per_node`` is below 1.
        """
        if virtual_nodes_per_node < 1:
            raise HashRingError(
                f"virtual_nodes_per_node must be >= 1, got {virtual_nodes_per_node}"
            )
        self._virtual_nodes_per_node = virtual_nodes_per_node
        self._hash_function: HashFunction = hash_function or Sha256HashFunction()
        self._entries: list[VirtualNode] = []
        self._node_ids: set[NodeID] = set()

    @property
    def virtual_nodes_per_node(self) -> int:
        """Number of ring positions each physical node occupies."""
        return self._virtual_nodes_per_node

    def add_node(self, node_id: NodeID) -> None:
        """Insert ``node_id`` and all of its virtual nodes into the ring.

        Idempotent: a node already on the ring is left untouched, so a node
        re-announcing itself cannot duplicate its replicas.
        """
        if node_id in self._node_ids:
            _logger.debug(
                "node already on ring; add ignored",
                extra={"node_id": node_id.value, "ring_nodes": len(self._node_ids)},
            )
            return
        for index in range(self._virtual_nodes_per_node):
            virtual_node = VirtualNode(
                node_id=node_id,
                virtual_index=index,
                hash_position=self._hash_function.hash(self._virtual_key(node_id, index)),
            )
            bisect.insort(self._entries, virtual_node, key=_entry_key)
        self._node_ids.add(node_id)
        # Adapter-level detail at DEBUG: OwnershipService logs the
        # corresponding membership event at INFO, and duplicating it here
        # would double every cluster change in the log stream.
        _logger.debug(
            "node added to ring",
            extra={
                "node_id": node_id.value,
                "virtual_nodes": self._virtual_nodes_per_node,
                "ring_nodes": len(self._node_ids),
            },
        )

    def remove_node(self, node_id: NodeID) -> None:
        """Remove ``node_id`` and all of its virtual nodes from the ring.

        Idempotent: removing an absent node is a no-op, so repeated failure
        handling for the same node stays safe.
        """
        if node_id not in self._node_ids:
            _logger.debug(
                "node absent from ring; remove ignored",
                extra={"node_id": node_id.value, "ring_nodes": len(self._node_ids)},
            )
            return
        # Filtering rebuilds the list in O(N·V) while preserving sort order.
        # Removal is rare relative to lookup, so the simpler code wins over
        # bisecting out each replica individually.
        self._entries = [entry for entry in self._entries if entry.node_id != node_id]
        self._node_ids.discard(node_id)
        _logger.debug(
            "node removed from ring",
            extra={"node_id": node_id.value, "ring_nodes": len(self._node_ids)},
        )

    def get_owner(self, domain: DomainName) -> NodeID:
        """Return the node that owns ``domain``.

        Only the normalised domain is hashed — never a full URL — so every
        URL on a host resolves to the same owner.

        Raises:
            HashRingError: If the ring contains no nodes.
        """
        if not self._entries:
            raise HashRingError(f"cannot resolve owner of {domain.value!r}: ring is empty")
        position = self._hash_function.hash(domain.value)
        # `_LOWEST_NODE_ID`/`_LOWEST_VIRTUAL_INDEX` are unreachable for real
        # entries, so this sentinel sorts strictly below every virtual node at
        # `position` and bisect_left lands on the first entry at or after it.
        sentinel: _EntryKey = (position, _LOWEST_NODE_ID, _LOWEST_VIRTUAL_INDEX)
        index = bisect.bisect_left(self._entries, sentinel, key=_entry_key)
        if index == len(self._entries):
            index = 0  # Wrap past the end of the ring.
        return self._entries[index].node_id

    def contains(self, node_id: NodeID) -> bool:
        """Return whether ``node_id`` is currently on the ring."""
        return node_id in self._node_ids

    def size(self) -> int:
        """Return the number of physical nodes on the ring."""
        return len(self._node_ids)

    def clear(self) -> None:
        """Remove every node from the ring."""
        self._entries.clear()
        self._node_ids.clear()
        _logger.debug("ring cleared", extra={"ring_nodes": 0})

    def nodes(self) -> Sequence[NodeID]:
        """Return every physical node on the ring, ordered by identifier."""
        return tuple(sorted(self._node_ids, key=lambda node_id: node_id.value))

    def virtual_nodes(self) -> Sequence[VirtualNode]:
        """Return every virtual node, in ring order."""
        return tuple(self._entries)

    def snapshot(self) -> RingSnapshot:
        """Return an immutable point-in-time view of the ring."""
        return RingSnapshot(
            nodes=tuple(self.nodes()),
            virtual_nodes=tuple(self._entries),
            virtual_nodes_per_node=self._virtual_nodes_per_node,
        )

    @staticmethod
    def _virtual_key(node_id: NodeID, index: int) -> str:
        """Return the string hashed to place replica ``index`` of ``node_id``.

        The separator keeps ``node-1``/replica ``12`` distinct from
        ``node-11``/replica ``2``; ``#`` cannot occur in a ``NodeID``.
        """
        return f"{node_id.value}#{index}"

    def __repr__(self) -> str:
        return (
            f"ConsistentHashRing(nodes={len(self._node_ids)}, "
            f"virtual_nodes_per_node={self._virtual_nodes_per_node}, "
            f"entries={len(self._entries)})"
        )
