"""The :class:`SchedulerService`."""

from crawler.core.events import URLDequeued, URLQueued
from crawler.core.interfaces import Frontier
from crawler.core.logging import get_logger
from crawler.core.models import (
    DispatchCandidate,
    DispatchDecision,
    FrontierSnapshot,
    QueueEntry,
)

_logger = get_logger(__name__)


class SchedulerService:
    """Decides *which* URL is dispatched next, and whether it may go now.

    The scheduler sits between the frontier and the fetcher so that ordering
    is decided independently of fetching. A fetcher can then be replaced,
    parallelised, or stubbed without touching scheduling policy, and
    scheduling can be tested exhaustively without a network.

    Dispatch runs in three steps — **inspect, decide, consume**:

    1. :meth:`Frontier.peek_candidate` yields a :class:`DispatchCandidate`
       without removing it.
    2. :meth:`_decide` returns a :class:`DispatchDecision`.
    3. Only an allowed decision consumes the entry.

    Today step 2 always allows, so behaviour is identical to dequeueing
    directly. The shape exists because per-domain politeness slots into step
    2: a rate-limited URL must stay queued, which means the decision has to
    be made *before* anything is removed.

    **A note for that milestone.** Steps 1 and 3 are currently separated by
    no suspension point — ``peek_candidate`` and ``dequeue`` complete
    synchronously when awaited, so no other task can interleave and the
    entry consumed is necessarily the one inspected. When :meth:`_decide`
    starts performing I/O (a token-bucket read), that stops being true, and
    concurrent dispatchers would then need the inspect-to-consume window
    closed explicitly.
    """

    def __init__(self, frontier: Frontier) -> None:
        self._frontier = frontier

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
        """Return the next entry to crawl, or ``None`` if nothing is ready.

        ``None`` means either that the frontier is empty or that the next
        candidate was not allowed to proceed. A candidate held back stays
        queued and is offered again on the following call.

        This is the end of the pipeline for now. A future fetcher consumes
        what this returns; the scheduler forms no opinion about what happens
        to it afterwards.
        """
        candidate = await self._frontier.peek_candidate()
        if candidate is None:
            return None

        decision = self._decide(candidate)
        if not decision.allowed:
            _logger.debug(
                "dispatch withheld",
                extra={
                    "url": candidate.entry.url.value,
                    "domain": candidate.domain.value,
                    "reason": decision.reason,
                },
            )
            return None

        entry = await self._frontier.dequeue()
        if entry is None:  # pragma: no cover - no suspension point above
            return None

        depth = await self._frontier.size()
        event = URLDequeued(url=entry.url, priority=entry.priority, frontier_depth=depth)
        _logger.info(
            "url dispatched",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "url": entry.url.value,
                "domain": candidate.domain.value,
                "priority": entry.priority.name,
                "reason": decision.reason,
                "frontier_depth": depth,
            },
        )
        return entry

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

    def _decide(self, candidate: DispatchCandidate) -> DispatchDecision:
        """Return whether ``candidate`` may be dispatched now.

        Ordering has already chosen this candidate; the only question left is
        whether anything should hold it back. Nothing does yet, so every
        candidate is allowed and dispatch behaves exactly as an unconditional
        dequeue.

        The per-domain politeness controller replaces this body. It will need
        to await a token-bucket read, so this becomes a coroutine then — see
        the class docstring for what that implies about the window between
        inspecting and consuming.
        """
        return DispatchDecision.allow(candidate)
