"""A frontier whose queued work survives the process.

Implements the same :class:`~crawler.core.interfaces.Frontier` port
:class:`LocalFrontier` does, and is chosen in its place at the composition
root when durability is switched on. Nothing above the port can tell the two
apart, which is the point: the scheduler, the router, the crawl service, and
the loop are all unchanged by this milestone and none of them learns that a
database exists.

## The design in one line

Ordering lives in memory; durability lives on disk; neither reimplements the
other.

:class:`LocalFrontier` already has the tested implementation of priority,
deterministic ageing, FIFO tie-breaking, bounded capacity, and O(1)
selection. This class owns none of that. It delegates every ordering decision
to a `LocalFrontier` it holds, and separately writes each *mutation* to a
journal so the same queue can be rebuilt after a restart.

The alternative — a priority queue implemented in SQL — was rejected outright.
It would put the ageing formula in two places, one in Python and one in an
``ORDER BY``, and the first change to either would make a restarted crawler
dispatch in a different order than a running one. Worse, it would put a
database round trip on `peek_candidates`, which runs on every dispatch.

## What that buys

Reads cost nothing. `peek`, `peek_candidates`, `size`, `empty`, and
`snapshot` never touch the journal — they are the in-memory frontier's own
answers, at the in-memory frontier's own speed. Only the three operations
that *change* what is queued write anything.

## Write ordering, and which way to be wrong

Every mutation journals **before** it touches memory, and compensates if
memory then refuses. That direction is deliberate. A journal briefly ahead of
memory can, at worst, restore a URL that was never really queued — one extra
fetch. A journal briefly behind memory loses a URL that was queued, and
deduplication guarantees nothing will ever reintroduce it. For a crawler the
first failure is invisible and the second is permanent, so the writes are
ordered to make the first one the only one that can happen.
"""

from collections.abc import Sequence
from typing import final

from crawler.core.domain import CrawlPriority
from crawler.core.exceptions import FrontierFullError, PersistenceError
from crawler.core.logging import get_logger
from crawler.core.models import DispatchCandidate, FrontierSnapshot, QueueEntry
from crawler.infrastructure.persistence.frontier_store import (
    RecoveryResult,
    SqliteFrontierStore,
)
from crawler.infrastructure.scheduling.local_frontier import LocalFrontier

_logger = get_logger(__name__)


@final
class DurableFrontier:
    """A :class:`LocalFrontier` whose contents are journalled and recoverable.

    **Concurrency.** Like the frontier it wraps, no method awaits while
    mutating state: the journal's writes are synchronous, so an enqueue or a
    take runs to completion without another task interleaving. That is what
    preserves the scheduler's inspect-to-consume window — the property that
    lets a politeness check hold a rate-limited URL in the queue rather than
    having to put it back — and it is the reason the store is not run on a
    worker thread.

    **Counters** are cumulative and monotonic, so the metrics surface can
    expose them as counters and let whoever is scraping choose a window.
    """

    __slots__ = ("_dequeued", "_enqueued", "_memory", "_recovery", "_store")

    def __init__(
        self,
        memory: LocalFrontier,
        store: SqliteFrontierStore,
    ) -> None:
        """Compose an in-memory frontier with a journal.

        Neither is created here. The composition root builds both and hands
        them over, so this class has no opinion about where the journal lives
        or how the queue is configured — and a test can pass an in-memory
        journal without anything special happening.

        Args:
            memory: The ordering authority. Not consulted about durability.
            store: The durability authority. Not consulted about ordering.
        """
        self._memory = memory
        self._store = store
        self._recovery: RecoveryResult | None = None
        self._enqueued = 0
        self._dequeued = 0

    @property
    def capacity(self) -> int:
        """Maximum number of entries the frontier will hold."""
        return self._memory.capacity

    @property
    def aging_interval_cycles(self) -> int:
        """Dispatches a waiting entry endures per promotion level."""
        return self._memory.aging_interval_cycles

    @property
    def storage_path(self) -> str:
        """Where queued work is journalled."""
        return self._store.path

    @property
    def recovery(self) -> RecoveryResult | None:
        """What the last :meth:`recover` restored, or ``None`` if never run."""
        return self._recovery

    @property
    def enqueued_total(self) -> int:
        """URLs accepted since this process started."""
        return self._enqueued

    @property
    def dequeued_total(self) -> int:
        """URLs dispatched since this process started."""
        return self._dequeued

    async def recover(self) -> RecoveryResult:
        """Restore journalled work into the in-memory queue, in arrival order.

        Called once at startup, before anything dispatches. Entries are
        replayed through the ordinary in-memory :meth:`LocalFrontier.enqueue`
        in the order they originally arrived, so the recovered queue
        dispatches in the same order the old process would have — the
        priorities are the entries' own, and the tie-breaking is arrival
        order, which is exactly what was preserved.

        What does **not** survive is accrued ageing: every recovered entry
        starts its promotion clock again. Since they all restart together
        their order relative to one another is unchanged, and only the
        absolute wait a long-queued ``LOW`` URL had already served is lost.
        Persisting the cycle counter would fix that at the cost of reaching
        into the in-memory frontier's private scheduling state, which is not
        a trade worth making for a counter that resets at most once per
        restart.

        Recovery **stops at capacity**. A journal holding more than the
        configured `max_size` — written by a node configured with a larger
        one — restores what fits and reports the rest as dropped rather than
        raising, because a node that refuses to start because it was given
        too much work is worse than one that starts with as much as it agreed
        to hold.

        Returns:
            What was restored.

        Raises:
            PersistenceError: If the journal cannot be read. Allowed to
                propagate: a node told to be durable that cannot read its own
                queue must not start and quietly crawl nothing.
        """
        result = self._store.recover()
        restored = 0
        for entry in result.entries:
            try:
                await self._memory.enqueue(entry)
            except FrontierFullError:
                _logger.warning(
                    "recovered work exceeds this node's frontier capacity; the rest is dropped",
                    extra={
                        "capacity": self._memory.capacity,
                        "recovered": result.total,
                        "restored": restored,
                        "dropped": result.total - restored,
                    },
                )
                break
            restored += 1
        self._recovery = result
        if result.recovered_anything:
            _logger.info(
                "frontier restored",
                extra={"restored": restored, "path": self._store.path},
            )
        return result

    async def enqueue(self, entry: QueueEntry) -> None:
        """Add ``entry`` to the frontier and to the journal.

        The journal is written first and compensated if the in-memory queue
        refuses — see this module's docstring for why that direction.

        Raises:
            FrontierFullError: If the frontier is at capacity. Nothing is
                queued and nothing is left in the journal.
            PersistenceError: If the journal cannot be written. The entry is
                **not** queued in memory either, so the caller's failure is
                the whole truth rather than half of it.
        """
        self._store.record_enqueued(entry)
        try:
            await self._memory.enqueue(entry)
        except FrontierFullError:
            # Compensate, so a journal that briefly held an entry the queue
            # refused does not resurrect it on the next restart.
            self._store.record_discarded(entry)
            raise
        self._enqueued += 1

    async def dequeue(self) -> QueueEntry | None:
        """Remove and return the next entry, journalling the dispatch."""
        entry = await self._memory.dequeue()
        if entry is None:
            return None
        self._record_taken(entry)
        self._dequeued += 1
        return entry

    async def take(self, candidate: DispatchCandidate) -> QueueEntry | None:
        """Remove and return the entry behind ``candidate``, journalling it."""
        entry = await self._memory.take(candidate)
        if entry is None:
            return None
        self._record_taken(entry)
        self._dequeued += 1
        return entry

    async def peek(self) -> QueueEntry | None:
        """Return the next entry without removing it. Reads memory only."""
        return await self._memory.peek()

    async def peek_candidate(self) -> DispatchCandidate | None:
        """Return the next candidate, unconsumed. Reads memory only."""
        return await self._memory.peek_candidate()

    async def peek_candidates(self, limit: int) -> Sequence[DispatchCandidate]:
        """Return up to ``limit`` candidates in dispatch order, unconsumed.

        The hot path, and it touches no storage at all: the journal records
        what is queued, and what dispatches next is a question the in-memory
        queue can already answer in O(limit).
        """
        return await self._memory.peek_candidates(limit)

    async def size(self) -> int:
        """Return the number of queued entries. Reads memory only."""
        return await self._memory.size()

    async def empty(self) -> bool:
        """Return whether the frontier holds no entries. Reads memory only."""
        return await self._memory.empty()

    async def clear(self) -> None:
        """Discard every queued entry, from memory and from the journal.

        Memory first here, inverting the order every other mutation uses. The
        reasoning is the same: the safe direction is a journal that holds
        more than memory does, and clearing the journal first would leave a
        crash in between with a queue that memory still believes in and disk
        has forgotten.

        Raises:
            PersistenceError: If the journal cannot be cleared. Memory has
                already been emptied, so the discrepancy is a journal holding
                work no longer queued — recoverable, and reported.
        """
        await self._memory.clear()
        self._store.clear()

    async def snapshot(self) -> FrontierSnapshot:
        """Return an immutable metrics view. Reads memory only."""
        return await self._memory.snapshot()

    def effective_priority(
        self, entry_priority: CrawlPriority, waited_cycles: int
    ) -> CrawlPriority:
        """Return the priority an entry is scheduled at after ageing.

        Delegated rather than reimplemented: a caller reporting *why* an entry
        was chosen must get the same answer whichever frontier it was handed,
        and two copies of the formula is one more than the number that can be
        kept in agreement.
        """
        return self._memory.effective_priority(entry_priority, waited_cycles)

    def storage_bytes(self) -> int:
        """Return how much disk the journal occupies."""
        return self._store.storage_bytes()

    def in_flight_count(self) -> int:
        """Return how many dispatched entries the journal still remembers.

        Not the same as "iterations running now" — the journal keeps a bounded
        recent history, because nothing tells it when an iteration finished.
        It is the number a crash would restore.
        """
        return self._store.in_flight_count()

    async def aclose(self) -> None:
        """Close the journal.

        Queued work is left in place on purpose. A stop is not a reason to
        forget what is queued — recovering it is the entire point — so
        shutdown closes the file and leaves the rows for the next process.
        """
        self._store.close()
        _logger.info(
            "frontier journal closed",
            extra={
                "path": self._store.path,
                "enqueued": self._enqueued,
                "dequeued": self._dequeued,
            },
        )

    def __repr__(self) -> str:
        return (
            f"DurableFrontier(path={self._store.path!r}, "
            f"capacity={self._memory.capacity}, "
            f"enqueued={self._enqueued}, dequeued={self._dequeued})"
        )

    def _record_taken(self, entry: QueueEntry) -> None:
        """Journal a dispatch, without letting a journal fault lose the work.

        The entry is already out of the in-memory queue when this runs, so
        raising here would drop it on the floor: the caller would see an
        exception and the URL would exist nowhere. Instead the failure is
        logged and the dispatch proceeds. The cost is that a crash *may*
        restore this URL — which is the harmless direction, and the same one
        every other write in this class is ordered to prefer.
        """
        try:
            self._store.record_taken(entry)
        except PersistenceError as error:
            _logger.warning(
                "could not journal a dispatch; a crash may re-queue this URL",
                extra={"url": entry.url.value, "detail": error.message},
            )
