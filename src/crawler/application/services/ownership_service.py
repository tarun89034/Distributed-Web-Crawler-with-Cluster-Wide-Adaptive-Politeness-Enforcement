"""The :class:`OwnershipService` skeleton."""

from crawler.core.interfaces import HashRing, OwnershipRepository


class OwnershipService:
    """Coordinates which node is responsible for which domain.

    Will consult the consistent-hash ring to compute assignments and the
    ownership repository to record them. Behaviour arrives with the
    consistent-hashing milestone; this class currently only declares its
    collaborators.
    """

    def __init__(
        self,
        ownership_repository: OwnershipRepository,
        hash_ring: HashRing,
    ) -> None:
        self._ownership_repository = ownership_repository
        self._hash_ring = hash_ring
