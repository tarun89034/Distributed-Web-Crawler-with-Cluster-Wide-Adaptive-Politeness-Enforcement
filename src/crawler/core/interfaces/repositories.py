"""Persistence ports.

Repositories abstract where cluster state lives (Redis, in the planned
deployment) behind async protocols. Adapters raise
:class:`~crawler.core.exceptions.PersistenceError` (or a more specific
subclass) on storage failures.
"""

from collections.abc import Iterable, Sequence
from typing import Protocol

from crawler.core.models import BloomSnapshot, Heartbeat, Ownership, QueueEntry, RateState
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
    """Stores the per-domain crawl frontier (URLs waiting to be fetched).

    **Reserved for future extension. Intentionally unimplemented.**

    This port describes a *domain-partitioned* store: work indexed by the
    domain it belongs to, so a caller can ask for one domain's queue without
    reading the rest. Nothing implements it and nothing calls it.

    Durability arrived through :class:`~crawler.core.interfaces.Frontier`
    instead, because what needed to survive a restart was the node's *dispatch
    queue* — one ordered sequence — rather than a per-domain index. The two
    are different shapes and the difference matters: a dispatch queue answers
    "what is next?", which is the question the scheduler asks, and a
    domain-partitioned store answers "what is outstanding for this host?",
    which nothing currently asks.

    It is retained rather than deleted for two reasons. It is part of the
    public API as ``CHANGELOG.md`` defines it, so removing it would be a
    breaking change for a symbol that costs nothing to keep. And the question
    it answers is a real one — per-domain frontier inspection, or a shared
    store for a deployment that wanted work to outlive the node holding it —
    so the shape is worth preserving for whoever needs it.

    Anything implementing this must not be mistaken for a replacement for
    ``Frontier``: the scheduler dispatches through that port and only that
    port, and a second queue that the scheduler could not see would be work
    the crawler never performs.
    """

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
    """Stores the probabilistic set of already-seen URLs.

    The port offers exactly one mutating operation, and it is atomic. There
    is deliberately no ``contains`` and no ``add``: separate query and update
    calls would let two nodes both observe "not seen" for the same URL before
    either recorded it, and both would go on to crawl it. A filter that can
    be used that way has no deduplication guarantee at all, only a strong
    tendency, so the unsafe decomposition is not reachable from here.
    """

    async def check_and_add(self, url: URL) -> bool:
        """Record ``url`` as seen and report whether it already was.

        One indivisible operation. Concurrent callers racing on the same URL
        see exactly one ``False`` between them, whichever node they run on.

        Returns:
            ``True`` if the URL had already been recorded, ``False`` if this
            call is what recorded it. ``True`` may be a false positive — that
            is the trade the filter makes — but never a false negative: a URL
            that was recorded always reports as seen.

        Raises:
            BloomFilterError: If the filter cannot be queried or updated.
        """
        ...

    async def snapshot(self) -> BloomSnapshot:
        """Return an estimated view of the filter's current state.

        Raises:
            BloomFilterError: If the filter cannot be read.
        """
        ...
