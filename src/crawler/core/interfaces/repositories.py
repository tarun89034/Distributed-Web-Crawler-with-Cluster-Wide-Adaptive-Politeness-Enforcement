"""Persistence ports.

Repositories abstract where cluster state lives (Redis, in the planned
deployment) behind async protocols. Adapters raise
:class:`~crawler.core.exceptions.PersistenceError` (or a more specific
subclass) on storage failures.
"""

from collections.abc import Sequence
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


class HeartbeatRepository(Protocol):
    """Stores node liveness signals."""

    async def record(self, heartbeat: Heartbeat) -> None:
        """Persist ``heartbeat`` as the latest signal from its node."""
        ...

    async def latest(self, node_id: NodeID) -> Heartbeat | None:
        """Return the most recent heartbeat from ``node_id``, if any."""
        ...

    async def latest_for_all(self) -> Sequence[Heartbeat]:
        """Return the most recent heartbeat of every known node."""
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

    async def get(self, domain: DomainName) -> RateState | None:
        """Return the rate state for ``domain``, if one has been recorded."""
        ...

    async def save(self, state: RateState) -> None:
        """Persist ``state`` for its domain."""
        ...


class BloomRepository(Protocol):
    """Stores the probabilistic set of already-seen URLs."""

    async def add(self, url: URL) -> None:
        """Mark ``url`` as seen."""
        ...

    async def might_contain(self, url: URL) -> bool:
        """Return whether ``url`` may have been seen (false positives possible)."""
        ...
