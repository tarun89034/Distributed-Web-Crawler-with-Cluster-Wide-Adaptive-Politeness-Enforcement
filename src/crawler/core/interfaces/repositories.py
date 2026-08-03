"""Persistence ports.

Repositories abstract where cluster state lives (Redis, in the planned
deployment) behind async protocols. Adapters raise
:class:`~crawler.core.exceptions.PersistenceError` (or a more specific
subclass) on storage failures.
"""

from collections.abc import Iterable, Sequence
from typing import Protocol

from crawler.core.models import Heartbeat, Ownership, QueueEntry, RateState
from crawler.core.value_objects import URL, DomainName, NodeID


class OwnershipRepository(Protocol):
    """Stores which node owns which domain."""

    async def get(self, domain: DomainName) -> Ownership | None:
        """Return the current ownership record for ``domain``, if any."""
        ...

    async def save(self, ownership: Ownership) -> None:
        """Persist ``ownership``, replacing any previous owner of the domain."""
        ...

    async def remove(self, domain: DomainName) -> None:
        """Delete the ownership record for ``domain`` if it exists."""
        ...

    async def list_all(self) -> Sequence[Ownership]:
        """Return every ownership record in the cluster."""
        ...


class RingMembershipRepository(Protocol):
    """Stores which nodes are currently members of the cluster.

    This is the *only* ring state that is shared. Domain assignments are
    never stored: every node rebuilds an identical ring from this membership
    and computes ownership locally.
    """

    async def add_node(self, node_id: NodeID) -> None:
        """Record ``node_id`` as a cluster member. Idempotent."""
        ...

    async def remove_node(self, node_id: NodeID) -> None:
        """Drop ``node_id`` from the membership set. Idempotent."""
        ...

    async def list_nodes(self) -> Sequence[NodeID]:
        """Return every member, ordered by identifier."""
        ...

    async def replace_nodes(self, node_ids: Iterable[NodeID]) -> None:
        """Atomically replace the membership set with ``node_ids``."""
        ...


class HeartbeatRepository(Protocol):
    """Stores node liveness signals.

    Entries are expected to expire on their own, so a node that stops
    publishing disappears without anyone deleting it.
    """

    async def publish_heartbeat(self, heartbeat: Heartbeat) -> None:
        """Persist ``heartbeat`` as the latest signal from its node."""
        ...

    async def load_heartbeat(self, node_id: NodeID) -> Heartbeat | None:
        """Return the most recent heartbeat from ``node_id``, if unexpired."""
        ...

    async def delete_heartbeat(self, node_id: NodeID) -> None:
        """Remove ``node_id``'s heartbeat entry. Idempotent."""
        ...

    async def latest_for_all(self) -> Sequence[Heartbeat]:
        """Return the most recent heartbeat of every node still present."""
        ...


class FrontierRepository(Protocol):
    """Stores the per-domain crawl frontier (URLs waiting to be fetched)."""

    async def push(self, entry: QueueEntry) -> None:
        """Add ``entry`` to its domain's frontier queue."""
        ...

    async def pop(self, domain: DomainName) -> QueueEntry | None:
        """Remove and return the next entry for ``domain``, or ``None`` if empty."""
        ...

    async def size(self, domain: DomainName) -> int:
        """Return the number of queued entries for ``domain``."""
        ...


class RateRepository(Protocol):
    """Stores per-domain token-bucket state."""

    async def save(self, state: RateState) -> None:
        """Persist ``state`` for its domain."""
        ...

    async def load(self, domain: DomainName) -> RateState | None:
        """Return the rate state for ``domain``, if one has been recorded."""
        ...

    async def delete(self, domain: DomainName) -> None:
        """Remove the rate state for ``domain``. Idempotent."""
        ...


class BloomRepository(Protocol):
    """Stores the probabilistic set of already-seen URLs."""

    async def add(self, url: URL) -> None:
        """Mark ``url`` as seen."""
        ...

    async def might_contain(self, url: URL) -> bool:
        """Return whether ``url`` may have been seen (false positives possible)."""
        ...
