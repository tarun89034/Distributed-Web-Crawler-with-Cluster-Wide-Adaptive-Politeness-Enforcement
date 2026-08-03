"""Models describing consistent-hash ring state.

These live in ``core`` rather than ``infrastructure.hashing`` so that the
``HashRing`` port can expose ring contents without the core layer importing
an adapter — the dependency rule only permits the reverse.
"""

from dataclasses import dataclass

from crawler.core.exceptions import ValidationError
from crawler.core.value_objects import NodeID


@dataclass(frozen=True, slots=True, kw_only=True)
class VirtualNode:
    """One replica of a physical node, placed at a single ring position.

    Spreading each physical node across many virtual nodes is what makes the
    ring's load distribution even; see :class:`RingSnapshot` for the whole
    picture.

    Attributes:
        node_id: The physical node this replica belongs to.
        virtual_index: Replica number within that node, ``0``-based. Combined
            with ``node_id`` it forms the key that produced ``hash_position``.
        hash_position: Position of this replica on the ring.

    Raises:
        ValidationError: If ``virtual_index`` or ``hash_position`` is negative.
    """

    node_id: NodeID
    virtual_index: int
    hash_position: int

    def __post_init__(self) -> None:
        if self.virtual_index < 0:
            raise ValidationError(f"virtual_index must be >= 0, got {self.virtual_index}")
        if self.hash_position < 0:
            raise ValidationError(f"hash_position must be >= 0, got {self.hash_position}")


@dataclass(frozen=True, slots=True, kw_only=True)
class RingSnapshot:
    """An immutable point-in-time view of a hash ring.

    Attributes:
        nodes: Physical nodes on the ring, ordered by identifier.
        virtual_nodes: Every replica, in ring order.
        virtual_nodes_per_node: Replica count configured per physical node.
    """

    nodes: tuple[NodeID, ...]
    virtual_nodes: tuple[VirtualNode, ...]
    virtual_nodes_per_node: int
