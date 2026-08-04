"""The :class:`SchedulerService`."""

from crawler.core.events import URLDequeued, URLQueued
from crawler.core.interfaces import Frontier
from crawler.core.logging import get_logger
from crawler.core.models import FrontierSnapshot, QueueEntry

_logger = get_logger(__name__)


class SchedulerService:
    """Decides *which* URL is dispatched next, and nothing else.

    The scheduler sits between the frontier and the fetcher so that ordering
    is decided independently of fetching. A fetcher can then be replaced,
    parallelised, or stubbed without touching scheduling policy, and
    scheduling can be tested exhaustively without a network.

    This milestone is pure ordering: no timing, no politeness, no rate
    limiting. Those arrive with the rate-limiting milestone and will gate
    *when* a dispatched entry may proceed, not *which* entry is chosen.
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
        """Return the next entry to crawl, or ``None`` if nothing is queued.

        This is the end of the pipeline for now. A future fetcher consumes
        what this returns; the scheduler forms no opinion about what happens
        to it afterwards.
        """
        entry = await self._frontier.dequeue()
        if entry is None:
            return None
        depth = await self._frontier.size()
        event = URLDequeued(url=entry.url, priority=entry.priority, frontier_depth=depth)
        _logger.info(
            "url dispatched",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "url": entry.url.value,
                "priority": entry.priority.name,
                "frontier_depth": depth,
            },
        )
        return entry

    async def peek_next(self) -> QueueEntry | None:
        """Return the entry that would dispatch next, without consuming it."""
        return await self._frontier.peek()

    async def pending(self) -> int:
        """Return how many entries are waiting."""
        return await self._frontier.size()

    async def is_idle(self) -> bool:
        """Return whether there is nothing left to dispatch."""
        return await self._frontier.empty()

    async def snapshot(self) -> FrontierSnapshot:
        """Return an immutable metrics view of the frontier."""
        return await self._frontier.snapshot()
