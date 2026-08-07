"""Frontier port: the queue of URLs waiting to be dispatched.

The *scheduling* queue a single node dispatches from, and the only port the
scheduler knows about.

**Durability is not visible here, deliberately.** Whether queued work survives
the process is a property of the implementation behind this port, not of the
contract: ``LocalFrontier`` keeps it in memory and ``DurableFrontier``
journals it, and every method below means exactly the same thing either way.
That is what lets durability be a deployment decision rather than a code path
— nothing above this file learns which one it was given.

Distinct from :class:`~crawler.core.interfaces.FrontierRepository`, which
describes a *domain-partitioned* store, is reserved for future extension, and
is intentionally unimplemented. Persistence arrived through this port instead,
since what needed to survive was the dispatch queue rather than a per-domain
index.
"""

from collections.abc import Sequence
from typing import Protocol

from crawler.core.models import DispatchCandidate, FrontierSnapshot, QueueEntry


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

    async def peek_candidate(self) -> DispatchCandidate | None:
        """Return the next entry as a candidate, or ``None`` if empty.

        The same selection as :meth:`peek`, wrapped with the scheduling
        context a dispatch decision needs — the domain and the arrival
        sequence. Inspecting work without consuming it is what lets a
        politeness check hold a rate-limited URL in the queue rather than
        having to put it back.

        Like :meth:`peek`, this advances no scheduling state.
        """
        ...

    async def peek_candidates(self, limit: int) -> Sequence[DispatchCandidate]:
        """Return up to ``limit`` candidates in dispatch order, unconsumed.

        A single head is not enough once dispatch can be gated: if the head's
        domain is rate-limited, an eligible URL further back must still be
        reachable, or one blocked domain would stall the whole node. The
        window is bounded so selection stays O(limit) rather than O(depth).

        Advances no scheduling state.
        """
        ...

    async def take(self, candidate: DispatchCandidate) -> QueueEntry | None:
        """Remove and return the entry behind ``candidate``.

        Counterpart to :meth:`peek_candidates`, for consuming an entry that
        is not necessarily the head. Returns ``None`` if the candidate is no
        longer queued.

        Only valid for a candidate obtained from a recent
        :meth:`peek_candidates` call; implementations may bound how far they
        search.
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
