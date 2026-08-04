"""Frontier port: the queue of URLs waiting to be dispatched.

Distinct from :class:`~crawler.core.interfaces.FrontierRepository`, which
describes a durable, domain-partitioned store for a later milestone. This
port is the *scheduling* queue a single node dispatches from.
"""

from typing import Protocol

from crawler.core.models import FrontierSnapshot, QueueEntry


class Frontier(Protocol):
    """A priority queue of URLs awaiting dispatch on this node.

    Implementations order entries by priority, preserve FIFO among entries of
    equal standing, and bound their own size.
    """

    async def enqueue(self, entry: QueueEntry) -> None:
        """Add ``entry`` to the frontier.

        Raises:
            FrontierFullError: If the frontier is at capacity. Backpressure
                is signalled rather than absorbed; entries are never dropped.
        """
        ...

    async def dequeue(self) -> QueueEntry | None:
        """Remove and return the next entry to dispatch.

        Returns ``None`` immediately when the frontier is empty rather than
        waiting — deciding what to do with an idle worker belongs to the
        caller, not the queue.
        """
        ...

    async def peek(self) -> QueueEntry | None:
        """Return the next entry without removing it, or ``None`` if empty.

        Peeking does not advance scheduling state, so it never affects which
        entry a subsequent :meth:`dequeue` selects.
        """
        ...

    async def size(self) -> int:
        """Return the number of queued entries."""
        ...

    async def empty(self) -> bool:
        """Return whether the frontier holds no entries."""
        ...

    async def clear(self) -> None:
        """Discard every queued entry."""
        ...

    async def snapshot(self) -> FrontierSnapshot:
        """Return an immutable metrics view of current frontier state."""
        ...
