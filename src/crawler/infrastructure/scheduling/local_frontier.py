"""In-memory priority frontier with deterministic ageing.

Implements the :class:`~crawler.core.interfaces.Frontier` port. See
``docs/Architecture.md`` for why the frontier is local and how ageing
prevents starvation.
"""

from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Final, final

from crawler.core.config import FrontierConfig
from crawler.core.domain import CrawlPriority
from crawler.core.exceptions import FrontierFullError
from crawler.core.logging import get_logger
from crawler.core.models import DispatchCandidate, FrontierSnapshot, QueueEntry

_logger = get_logger(__name__)

type Clock = Callable[[], datetime]

#: Priorities in ascending numeric order, which is descending urgency.
_PRIORITIES: Final = tuple(sorted(CrawlPriority))

#: The most urgent priority; ageing can never promote past it.
_BEST_PRIORITY: Final = _PRIORITIES[0]

#: How far into a bucket :meth:`LocalFrontier.take` will search. Candidates
#: come from a bounded lookahead, so a match is always near the front; the
#: bound stops a stale candidate from costing a full-queue scan.
_TAKE_SCAN_LIMIT: Final = 4096


def _utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True, slots=True)
class _PendingEntry:
    """Internal bookkeeping around a queued :class:`QueueEntry`.

    Not a domain model and never exposed: it holds only the scheduling
    metadata the frontier needs, so ``QueueEntry`` stays free of queue
    mechanics and is reused unchanged.

    Attributes:
        entry: The domain work item.
        sequence: Global monotonic arrival number, used to break ties in
            FIFO order.
        enqueued_cycle: Value of the frontier's cycle counter on arrival;
            the basis for how much ageing has accrued.
        enqueued_at: Wall-clock arrival time, used only for metrics.
    """

    entry: QueueEntry
    sequence: int
    enqueued_cycle: int
    enqueued_at: datetime


@final
class LocalFrontier:
    """Bounded priority queue of URLs awaiting dispatch on this node.

    **Ordering.** Entries are dispatched by *effective* priority, and by
    arrival order among entries of equal effective priority. Effective
    priority is the entry's base priority promoted by how long it has
    waited::

        effective = max(HIGH, base - waited_cycles // aging_interval)

    where ``waited_cycles`` counts dispatches that have occurred since the
    entry was queued. A ``LOW`` entry therefore becomes ``NORMAL`` after one
    ageing interval and ``HIGH`` after two, and from then on competes on
    arrival order — where it beats every URL queued after it. That bounds
    its wait even under a continuous stream of ``HIGH`` traffic, with no
    randomness and no weighting. See ``docs/Architecture.md`` for the
    starvation argument in full.

    **Cost.** Entries are held in one FIFO deque per base priority. Within a
    deque the head is always the oldest and therefore the most promoted
    member, so selecting the next entry only needs to compare the three
    heads: every operation is O(1) in the number of queued URLs, not O(n).

    **Concurrency.** Methods are ``async`` to match the port, but none of
    them awaits while mutating state, so each runs to completion without
    interleaving on a single event loop. No lock is taken, because there is
    no suspension point to protect.
    """

    __slots__ = ("_aging_interval", "_buckets", "_clock", "_cycle", "_max_size", "_sequence")

    def __init__(
        self,
        config: FrontierConfig,
        *,
        clock: Clock | None = None,
    ) -> None:
        """Initialise an empty frontier.

        Args:
            config: Capacity and ageing settings.
            clock: Source of the current time, used for metrics only.
                Injectable so tests can assert ages deterministically.
        """
        self._max_size = config.max_size
        self._aging_interval = config.aging_interval_cycles
        self._clock = clock if clock is not None else _utc_now
        self._buckets: dict[CrawlPriority, deque[_PendingEntry]] = {
            priority: deque() for priority in _PRIORITIES
        }
        self._sequence = 0
        self._cycle = 0

    @property
    def capacity(self) -> int:
        """Maximum number of entries the frontier will hold."""
        return self._max_size

    @property
    def aging_interval_cycles(self) -> int:
        """Dispatches a waiting entry endures per promotion level."""
        return self._aging_interval

    async def enqueue(self, entry: QueueEntry) -> None:
        """Add ``entry`` to the frontier.

        Raises:
            FrontierFullError: If the frontier is at capacity. The entry is
                not queued and nothing is discarded to make room.
        """
        current_size = self._size()
        if current_size >= self._max_size:
            raise FrontierFullError(
                f"frontier is full ({current_size}/{self._max_size}); "
                f"cannot enqueue {entry.url.value!r}"
            )
        self._sequence += 1
        self._buckets[entry.priority].append(
            _PendingEntry(
                entry=entry,
                sequence=self._sequence,
                enqueued_cycle=self._cycle,
                enqueued_at=self._clock(),
            )
        )
        _logger.debug(
            "frontier enqueue",
            extra={
                "url": entry.url.value,
                "priority": entry.priority.name,
                "frontier_depth": current_size + 1,
            },
        )

    async def dequeue(self) -> QueueEntry | None:
        """Remove and return the next entry, or ``None`` when empty.

        Advances the cycle counter, which is what accrues ageing for every
        entry still waiting.
        """
        selected = self._select()
        if selected is None:
            return None
        priority, pending = selected
        self._buckets[priority].popleft()
        self._cycle += 1
        _logger.debug(
            "frontier dequeue",
            extra={
                "url": pending.entry.url.value,
                "priority": pending.entry.priority.name,
                "waited_cycles": self._cycle - 1 - pending.enqueued_cycle,
            },
        )
        return pending.entry

    async def peek(self) -> QueueEntry | None:
        """Return the next entry without removing it, or ``None`` if empty.

        The cycle counter is untouched, so peeking never changes which entry
        a later :meth:`dequeue` selects.
        """
        selected = self._select()
        return None if selected is None else selected[1].entry

    async def peek_candidate(self) -> DispatchCandidate | None:
        """Return the next entry as a :class:`DispatchCandidate`.

        Selects exactly as :meth:`peek` does and advances no state, adding
        the domain and arrival sequence a dispatch decision needs. The domain
        is derived once here rather than on each read of the entry, keeping
        the per-dispatch cost of a politeness lookup to a dictionary access.
        """
        selected = self._select()
        if selected is None:
            return None
        pending = selected[1]
        return DispatchCandidate.from_entry(pending.entry, pending.sequence)

    async def peek_candidates(self, limit: int) -> Sequence[DispatchCandidate]:
        """Return up to ``limit`` candidates in dispatch order, unconsumed.

        A bounded k-way merge across the priority buckets. Within a bucket
        entries are already ordered by ``(effective priority, arrival)`` —
        an older entry can only be *more* promoted than a younger one — so
        merging the three cursors yields true dispatch order without sorting
        anything. Cost is O(limit), independent of queue depth.

        Advances no scheduling state.

        Raises:
            ValueError: If ``limit`` is not positive.
        """
        if limit < 1:
            raise ValueError(f"limit must be >= 1, got {limit}")

        cursors = dict.fromkeys(self._buckets, 0)
        candidates: list[DispatchCandidate] = []
        while len(candidates) < limit:
            best_priority: CrawlPriority | None = None
            best_pending: _PendingEntry | None = None
            best_key: tuple[int, int] | None = None
            for priority, bucket in self._buckets.items():
                index = cursors[priority]
                if index >= len(bucket):
                    continue
                pending = bucket[index]
                key = (
                    int(
                        self.effective_priority(
                            pending.entry.priority, self._cycle - pending.enqueued_cycle
                        )
                    ),
                    pending.sequence,
                )
                if best_key is None or key < best_key:
                    best_key, best_priority, best_pending = key, priority, pending
            if best_pending is None or best_priority is None:
                break
            cursors[best_priority] += 1
            candidates.append(
                DispatchCandidate.from_entry(best_pending.entry, best_pending.sequence)
            )
        return tuple(candidates)

    async def take(self, candidate: DispatchCandidate) -> QueueEntry | None:
        """Remove and return the entry behind ``candidate``.

        Lets the scheduler consume an entry that is not the head, which is
        what happens when the head's domain is rate-limited and an eligible
        URL further back goes instead.

        The search is bounded by :data:`_TAKE_SCAN_LIMIT` positions into the
        candidate's bucket, so a stale candidate costs a bounded scan rather
        than a walk of the whole queue. Returns ``None`` if the entry is not
        found within that bound.

        Like :meth:`dequeue`, this counts as a dispatch and advances the
        cycle counter, so ageing accrues whichever entry was taken.
        """
        bucket = self._buckets[candidate.entry.priority]
        for index, pending in enumerate(bucket):
            if index >= _TAKE_SCAN_LIMIT:
                break
            if pending.sequence != candidate.enqueue_sequence:
                continue
            del bucket[index]
            self._cycle += 1
            _logger.debug(
                "frontier take",
                extra={
                    "url": pending.entry.url.value,
                    "priority": pending.entry.priority.name,
                    "position": index,
                    "waited_cycles": self._cycle - 1 - pending.enqueued_cycle,
                },
            )
            return pending.entry
        return None

    async def size(self) -> int:
        """Return the number of queued entries."""
        return self._size()

    async def empty(self) -> bool:
        """Return whether the frontier holds no entries."""
        return self._size() == 0

    async def clear(self) -> None:
        """Discard every queued entry.

        The sequence and cycle counters keep advancing rather than resetting,
        so arrival order and accrued ageing stay monotonic across a clear.
        """
        discarded = self._size()
        for bucket in self._buckets.values():
            bucket.clear()
        _logger.debug("frontier cleared", extra={"discarded": discarded})

    async def snapshot(self) -> FrontierSnapshot:
        """Return an immutable metrics view of current state."""
        now = self._clock()
        oldest: datetime | None = None
        newest: datetime | None = None
        for bucket in self._buckets.values():
            if not bucket:
                continue
            # Each bucket is FIFO, so its head is its oldest arrival and its
            # tail its newest; three comparisons cover the whole frontier.
            head, tail = bucket[0].enqueued_at, bucket[-1].enqueued_at
            oldest = head if oldest is None else min(oldest, head)
            newest = tail if newest is None else max(newest, tail)
        return FrontierSnapshot(
            depth=self._size(),
            counts_by_priority={
                priority: len(bucket) for priority, bucket in self._buckets.items()
            },
            oldest_entry_age_seconds=None if oldest is None else (now - oldest).total_seconds(),
            newest_entry_age_seconds=None if newest is None else (now - newest).total_seconds(),
            capacity=self._max_size,
        )

    def effective_priority(
        self, entry_priority: CrawlPriority, waited_cycles: int
    ) -> CrawlPriority:
        """Return the priority an entry is scheduled at after ageing.

        Exposed so callers can report *why* an entry was chosen without
        reimplementing the formula.
        """
        promotions = waited_cycles // self._aging_interval
        promoted = max(int(_BEST_PRIORITY), int(entry_priority) - promotions)
        return CrawlPriority(promoted)

    def _select(self) -> tuple[CrawlPriority, _PendingEntry] | None:
        """Return the bucket and entry that should dispatch next.

        Only bucket heads are considered: a deque is ordered by arrival, so
        its head has waited longest and thus holds the best effective
        priority within that bucket. Ties are settled by arrival sequence,
        which is what lets a fully aged entry outrank newer urgent arrivals.
        """
        best: tuple[CrawlPriority, _PendingEntry] | None = None
        best_key: tuple[int, int] | None = None
        for priority, bucket in self._buckets.items():
            if not bucket:
                continue
            head = bucket[0]
            effective = self.effective_priority(
                head.entry.priority, self._cycle - head.enqueued_cycle
            )
            key = (int(effective), head.sequence)
            if best_key is None or key < best_key:
                best_key = key
                best = (priority, head)
        return best

    def _size(self) -> int:
        return sum(len(bucket) for bucket in self._buckets.values())

    def __repr__(self) -> str:
        return (
            f"LocalFrontier(depth={self._size()}, capacity={self._max_size}, "
            f"aging_interval={self._aging_interval})"
        )
