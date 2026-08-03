"""Domain-ownership resolution over a consistent-hash ring."""

from collections.abc import Iterable, Sequence
from typing import final

from crawler.core.interfaces import HashRing
from crawler.core.value_objects import DomainName, NodeID


@final
class HashRingOwnershipResolver:
    """Answers ownership questions by delegating to a :class:`HashRing`.

    Implements the :class:`~crawler.core.interfaces.OwnershipResolver` port.
    The resolver exists so callers ask domain-shaped questions ("is this mine?",
    "which of these are mine?") instead of reaching for ring internals; it holds
    a reference to the live ring, so answers track membership changes.
    """

    __slots__ = ("_ring",)

    def __init__(self, ring: HashRing) -> None:
        self._ring = ring

    def resolve(self, domain: DomainName) -> NodeID:
        """Return the node that owns ``domain``.

        Raises:
            HashRingError: If the ring contains no nodes.
        """
        return self._ring.get_owner(domain)

    def is_owned_by(self, domain: DomainName, node_id: NodeID) -> bool:
        """Return whether ``node_id`` owns ``domain``.

        Raises:
            HashRingError: If the ring contains no nodes.
        """
        return self._ring.get_owner(domain) == node_id

    def filter_owned(self, node_id: NodeID, domains: Iterable[DomainName]) -> Sequence[DomainName]:
        """Return the subset of ``domains`` owned by ``node_id``, order preserved.

        Duplicates in ``domains`` are preserved; de-duplication is the
        caller's concern.

        Raises:
            HashRingError: If the ring contains no nodes.
        """
        return tuple(domain for domain in domains if self._ring.get_owner(domain) == node_id)
