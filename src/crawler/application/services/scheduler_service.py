"""The :class:`SchedulerService`."""

from collections.abc import Sequence
from datetime import datetime

from crawler.core.events import DispatchBlocked, DomainEvent, URLDequeued, URLQueued
from crawler.core.interfaces import DispatchGate, EventPublisher, Frontier
from crawler.core.logging import get_logger
from crawler.core.models import (
    DispatchCandidate,
    DispatchDecision,
    FrontierSnapshot,
    QueueEntry,
)

_logger = get_logger(__name__)

#: Lookahead used when no gate is configured. One candidate suffices,
#: because a gate that never denies always picks the head.
_UNGATED_LOOKAHEAD = 1


class SchedulerService:
    """Decides which URL is dispatched next, and whether it may go now.

    The scheduler sits between the frontier and the fetcher so that ordering
    is decided independently of fetching. A fetcher can then be replaced,
    parallelised, or stubbed without touching scheduling policy, and
    scheduling can be tested exhaustively without a network.

    Dispatch runs in three steps — **inspect, decide, consume**:

    1. :meth:`Frontier.peek_candidates` yields a bounded window of
       :class:`DispatchCandidate` values without removing any.
    2. The :class:`~crawler.core.interfaces.DispatchGate` chooses one, or
       denies them all.
    3. Only an allowed candidate is taken from the frontier, and only then
       is its allowance charged.

    A denied candidate stays queued and is offered again next call. Nothing
    is discarded, reordered on rejection, or put back.

    Without a gate the scheduler behaves exactly as it did before politeness
    existed: a window of one, and the head always wins.

    **On the inspect-to-consume window.** Steps 1 to 3 contain no suspension
    point — the frontier and gate calls all complete synchronously when
    awaited, so no other task can interleave and the entry consumed is
    necessarily the one inspected. The local politeness engine needs no I/O,
    so this holds today. A gate that awaited a network round trip would
    break it, and concurrent dispatchers would then need the window closed
    explicitly.
    """

    def __init__(
        self,
        frontier: Frontier,
        gate: DispatchGate | None = None,
        *,
        lookahead: int | None = None,
        events: EventPublisher | None = None,
    ) -> None:
        """Initialise the scheduler.

        Args:
            frontier: Queue of URLs awaiting dispatch.
            gate: Politeness gate. Omit to dispatch without gating.
            lookahead: Candidates considered per dispatch. Defaults to one
                when ungated, and must be given when a gate is supplied that
                can deny — otherwise a blocked head would stall the node.
            events: Where this service's events are published, or ``None``
                to leave them as log records only.

        Raises:
            ValueError: If ``lookahead`` is not positive.
        """
        if lookahead is not None and lookahead < 1:
            raise ValueError(f"lookahead must be >= 1, got {lookahead}")
        self._frontier = frontier
        self._gate = gate
        self._lookahead = lookahead if lookahead is not None else _UNGATED_LOOKAHEAD
        self._events = events

    def _publish(self, event: DomainEvent) -> None:
        """Publish ``event``, if anything is listening.

        Called only *outside* the inspect-to-consume window — after ``take``
        has already returned — so a publisher, whatever its strategy, can
        never open a suspension point inside it. The port being synchronous
        makes that structural rather than a convention.
        """
        if self._events is not None:
            self._events.publish(event)

    async def submit(self, entry: QueueEntry) -> None:
        """Accept ``entry`` into the frontier.

        Raises:
            FrontierFullError: If the frontier is at capacity. Propagated
                deliberately — the caller must decide whether to shed load,
                wait, or fail, and no URL is silently discarded here.
        """
        await self._frontier.enqueue(entry)
        depth = await self._frontier.size()
        event = URLQueued(
            url=entry.url,
            priority=entry.priority,
            depth=entry.depth,
            frontier_depth=depth,
        )
        self._publish(event)
        _logger.info(
            "url queued",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "url": entry.url.value,
                "priority": entry.priority.name,
                "depth": entry.depth,
                "frontier_depth": depth,
            },
        )

    async def dispatch_next(self) -> QueueEntry | None:
        """Return the next entry to crawl, or ``None`` if nothing may go.

        ``None`` means either that the frontier is empty or that every
        candidate in the window was held back. Held candidates stay queued.

        This is the end of the pipeline for now. A future fetcher consumes
        what this returns; the scheduler forms no opinion about what happens
        to it afterwards.
        """
        candidates = await self._frontier.peek_candidates(self._lookahead)
        if not candidates:
            return None

        decision = self._decide(candidates)
        if not decision.allowed:
            self._log_blocked(decision)
            return None

        entry = await self._frontier.take(decision.candidate)
        if entry is None:  # pragma: no cover - no suspension point above
            return None

        if self._gate is not None:
            self._gate.reserve(decision.candidate)

        depth = await self._frontier.size()
        event = URLDequeued(url=entry.url, priority=entry.priority, frontier_depth=depth)
        self._publish(event)
        _logger.info(
            "url dispatched",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "url": entry.url.value,
                "domain": decision.candidate.domain.value,
                "priority": entry.priority.name,
                "reason": decision.reason,
                "frontier_depth": depth,
            },
        )
        return entry

    async def next_wakeup(self) -> datetime | None:
        """Return when a blocked domain next becomes dispatchable.

        ``None`` when nothing is waiting on politeness — either because no
        gate is configured or because work is dispatchable right now.

        Purely a computation. The scheduler never sleeps and owns no timer;
        a caller with an idle worker decides what to do with the deadline.
        """
        if self._gate is None:
            return None
        return self._gate.next_wakeup()

    async def peek_next(self) -> QueueEntry | None:
        """Return the entry that would dispatch next, without consuming it."""
        return await self._frontier.peek()

    async def peek_candidate(self) -> DispatchCandidate | None:
        """Return the next candidate with its scheduling context, unconsumed."""
        return await self._frontier.peek_candidate()

    async def pending(self) -> int:
        """Return how many entries are waiting."""
        return await self._frontier.size()

    async def is_idle(self) -> bool:
        """Return whether there is nothing left to dispatch."""
        return await self._frontier.empty()

    async def snapshot(self) -> FrontierSnapshot:
        """Return an immutable metrics view of the frontier."""
        return await self._frontier.snapshot()

    def _decide(self, candidates: Sequence[DispatchCandidate]) -> DispatchDecision:
        """Return which candidate may be dispatched, if any.

        Ordering has already chosen the window; the gate decides which of
        them may proceed. Without a gate the head always wins, which is
        exactly the pre-politeness behaviour.
        """
        if self._gate is None:
            return DispatchDecision.allow(candidates[0])
        return self._gate.select(candidates)

    def _log_blocked(self, decision: DispatchDecision) -> None:
        """Record that a dispatch was withheld, and why.

        At DEBUG rather than INFO: a rate-limited crawler withholds on every
        poll while it waits, so this is high-volume by nature. The dispatches
        that *do* happen are the INFO-level signal.
        """
        event = DispatchBlocked(
            domain=decision.domain,
            url=decision.candidate.entry.url,
            reason=decision.reason,
        )
        self._publish(event)
        _logger.debug(
            "dispatch blocked",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "url": decision.candidate.entry.url.value,
                "domain": decision.domain.value,
                "reason": decision.reason,
            },
        )
