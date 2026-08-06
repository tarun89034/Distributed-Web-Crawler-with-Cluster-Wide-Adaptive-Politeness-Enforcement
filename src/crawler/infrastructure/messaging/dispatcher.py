"""Event dispatch: carrying published facts to whoever subscribed.

Implements the :class:`~crawler.core.interfaces.EventDispatcher` port, twice —
the same shape the frontier and the rate policy take, where the composition
root chooses between two implementations of one port and nothing above it can
tell which it got:

- :class:`InlineEventDispatcher` delivers to every subscriber inside
  ``publish``, before it returns. The simplest correct design, and the right
  one while every subscriber is an in-process counter costing microseconds.
- :class:`QueuedEventDispatcher` appends to a bounded queue and returns; a
  single background task drains it in FIFO order. A slow subscriber then
  costs backlog instead of crawl time.

**Ordering.** Both preserve publication order exactly. Inline delivery is
sequential by construction; the queued dispatcher has one queue and one drain
task, so events leave in the order they arrived. That single-consumer design
is deliberate: draining on a pool would be faster and would interleave events
from one crawl iteration, and an event stream whose order cannot be trusted
is a stream every consumer has to re-sort or mistrust.

**Failure containment.** A subscriber's exception is counted, logged, and
goes no further — not to the publisher, not to the other subscribers, not to
the next event. Observers observe; nothing about the crawl may depend on how
well they do it. The first failure per subscriber is logged with a full
traceback at ERROR, because a raising subscriber is a bug; repeats log at
DEBUG, because a subscriber broken on every event would otherwise turn one
bug into a log flood that buries the crawl's own records.

**Overflow drops the newest, and drops are counted.** An observability queue
must never apply backpressure to the crawl it observes, so when the queue is
full the incoming event is discarded rather than the publisher delayed.
Newest rather than oldest, because subscribers have already been promised the
oldest events in order — evicting from the front would rewrite a history the
stream has partially delivered.
"""

import asyncio
import time
from collections import deque
from contextlib import suppress
from dataclasses import dataclass
from typing import Final, final

from crawler.core.events import DomainEvent
from crawler.core.interfaces import EventSubscriber
from crawler.core.logging import get_logger
from crawler.core.models import (
    MODE_INLINE,
    MODE_QUEUED,
    EventDispatchSnapshot,
    SubscriberReport,
)

_logger = get_logger(__name__)

#: How many queued events the drain task delivers before yielding the loop.
#: Large enough that a burst is cleared in one wake, small enough that a deep
#: backlog cannot hold the event loop for a visible stretch.
_DRAIN_YIELD_INTERVAL: Final = 128


@dataclass(slots=True)
class _SubscriberState:
    """One subscriber and the running totals of what it has been given.

    Mutable by design, like ``DomainPolitenessState``: these are running
    counters, and the immutable view a caller sees is built from them by
    :meth:`_DispatcherBase.snapshot`.
    """

    subscriber: EventSubscriber
    handled: int = 0
    failures: int = 0
    seconds_total: float = 0.0
    #: Whether this subscriber's failure has been reported loudly yet.
    failure_reported: bool = False

    def report(self) -> SubscriberReport:
        """Return the immutable view of these counters."""
        return SubscriberReport(
            name=self.subscriber.name,
            handled=self.handled,
            failures=self.failures,
            seconds_total=self.seconds_total,
        )


class _DispatcherBase:
    """Subscriber management and delivery, shared by both strategies.

    Everything that must not differ between the two lives here: which
    subscribers exist, the order they are delivered to, how a failure is
    contained, and what the counters mean. The subclasses decide only *when*
    delivery happens relative to ``publish`` — which is exactly the one thing
    the configuration switch changes.
    """

    __slots__ = ("_dispatch_seconds", "_dispatched", "_published", "_states")

    def __init__(self, subscribers: tuple[EventSubscriber, ...] = ()) -> None:
        self._states: list[_SubscriberState] = []
        self._published = 0
        self._dispatched = 0
        self._dispatch_seconds = 0.0
        for subscriber in subscribers:
            self.subscribe(subscriber)

    @property
    def subscriber_count(self) -> int:
        """How many subscribers are registered."""
        return len(self._states)

    @property
    def published_total(self) -> int:
        """Events accepted from publishers."""
        return self._published

    @property
    def dispatched_total(self) -> int:
        """Events delivered to the subscriber list."""
        return self._dispatched

    def subscribe(self, subscriber: EventSubscriber) -> None:
        """Register ``subscriber`` for every subsequently dispatched event.

        Raises:
            ValueError: If it is already registered — a duplicate would have
                every event counted twice, silently.
        """
        if any(state.subscriber is subscriber for state in self._states):
            raise ValueError(f"subscriber {subscriber.name!r} is already registered")
        self._states.append(_SubscriberState(subscriber=subscriber))

    def unsubscribe(self, subscriber: EventSubscriber) -> None:
        """Remove ``subscriber`` from the delivery list.

        Raises:
            ValueError: If it is not registered — the caller's picture of the
                wiring is wrong, and that is worth hearing about.
        """
        for index, state in enumerate(self._states):
            if state.subscriber is subscriber:
                del self._states[index]
                return
        raise ValueError(f"subscriber {subscriber.name!r} is not registered")

    async def aclose(self) -> None:
        """Release whatever the strategy holds. A no-op for inline dispatch."""
        return

    def _deliver(self, event: DomainEvent) -> None:
        """Hand ``event`` to every subscriber, containing whatever they raise.

        The boundary is drawn around a **single** subscriber, for the same
        reason ``CrawlerService._place`` draws it around a single link: one
        broken observer must not cost the others their view of the stream.
        """
        started = time.perf_counter()
        for state in self._states:
            handle_started = time.perf_counter()
            try:
                state.subscriber.handle(event)
            except Exception as error:
                state.failures += 1
                self._report_failure(state, event, error)
            else:
                state.handled += 1
            finally:
                state.seconds_total += time.perf_counter() - handle_started
        self._dispatched += 1
        self._dispatch_seconds += time.perf_counter() - started

    @staticmethod
    def _report_failure(state: _SubscriberState, event: DomainEvent, error: Exception) -> None:
        """Record a subscriber failure, loudly once and quietly thereafter."""
        if not state.failure_reported:
            state.failure_reported = True
            _logger.error(
                "event subscriber raised; the event stream continues without its view",
                exc_info=error,
                extra={
                    "subscriber": state.subscriber.name,
                    "event": type(event).__name__,
                    "event_id": str(event.event_id),
                },
            )
            return
        _logger.debug(
            "event subscriber raised again",
            extra={
                "subscriber": state.subscriber.name,
                "event": type(event).__name__,
                "error": type(error).__name__,
                "failures": state.failures,
            },
        )

    def _subscriber_reports(self) -> tuple[SubscriberReport, ...]:
        """Return the immutable per-subscriber views, in delivery order."""
        return tuple(state.report() for state in self._states)


@final
class InlineEventDispatcher(_DispatcherBase):
    """Delivers every event before ``publish`` returns.

    What a publisher pays is what the subscribers cost, which with the three
    built-in subscribers is single-digit microseconds — invisible beside the
    fetch each crawl event describes. The property bought for that price is
    that the stream is *synchronous with the facts*: when ``publish`` returns,
    every observer has seen the event, so a metric read immediately afterwards
    already includes it. Tests lean on that, and so does anyone reasoning
    about a log.
    """

    __slots__ = ()

    def publish(self, event: DomainEvent) -> None:
        """Deliver ``event`` to every subscriber, now."""
        self._published += 1
        self._deliver(event)

    def snapshot(self) -> EventDispatchSnapshot:
        """Return an immutable view of what this dispatcher has done."""
        return EventDispatchSnapshot(
            mode=MODE_INLINE,
            published=self._published,
            dispatched=self._dispatched,
            dispatch_seconds_total=self._dispatch_seconds,
            subscribers=self._subscriber_reports(),
        )

    def __repr__(self) -> str:
        return (
            f"InlineEventDispatcher(subscribers={len(self._states)}, published={self._published})"
        )


@final
class QueuedEventDispatcher(_DispatcherBase):
    """Accepts events immediately and delivers them from a background task.

    ``publish`` appends to a bounded deque and wakes the drain task; it never
    blocks and never raises. The drain task is started on the first publish
    made inside a running event loop — lazily, because a dispatcher is built
    at the composition root before any loop exists, and a component that
    needed a separate start call would either be one more lifecycle step every
    entry point must remember or a queue that silently never drains when one
    forgets. Events published before any loop runs simply wait; the backlog
    is delivered in order once one does, and :meth:`aclose` delivers whatever
    is still queued before letting go.

    The queue-wait clock is :func:`time.perf_counter` — monotonic, because a
    wall-clock adjustment between publish and delivery must not produce a
    negative wait.
    """

    __slots__ = (
        "_closed",
        "_dropped",
        "_pending",
        "_queue_capacity",
        "_queue_wait_seconds",
        "_task",
        "_wake",
    )

    def __init__(
        self,
        subscribers: tuple[EventSubscriber, ...] = (),
        *,
        queue_capacity: int,
    ) -> None:
        """Initialise the dispatcher.

        Args:
            subscribers: Delivery list, in order.
            queue_capacity: Events held while waiting for the drain task.
                Past it, new events are dropped and counted — observability
                must never apply backpressure to the crawl it observes.

        Raises:
            ValueError: If the capacity is below 1, which would be a queue
                that can hold nothing and drop everything.
        """
        if queue_capacity < 1:
            raise ValueError(f"queue_capacity must be >= 1, got {queue_capacity}")
        super().__init__(subscribers)
        self._queue_capacity = queue_capacity
        self._pending: deque[tuple[DomainEvent, float]] = deque()
        self._queue_wait_seconds = 0.0
        self._wake = asyncio.Event()
        self._task: asyncio.Task[None] | None = None
        self._closed = False
        # `dropped` appears on the shared snapshot but only this strategy can
        # produce one, so the counter lives here rather than on the base.
        self._dropped = 0

    __slots__ = (
        "_closed",
        "_dropped",
        "_pending",
        "_queue_capacity",
        "_queue_wait_seconds",
        "_task",
        "_wake",
    )

    @property
    def queue_depth(self) -> int:
        """Events accepted and not yet delivered."""
        return len(self._pending)

    @property
    def dropped_total(self) -> int:
        """Events discarded at the full queue or after close."""
        return self._dropped

    def publish(self, event: DomainEvent) -> None:
        """Queue ``event`` for delivery and return without waiting."""
        if self._closed or len(self._pending) >= self._queue_capacity:
            self._dropped += 1
            return
        self._published += 1
        self._pending.append((event, time.perf_counter()))
        self._ensure_draining()

    def snapshot(self) -> EventDispatchSnapshot:
        """Return an immutable view of what this dispatcher has done."""
        return EventDispatchSnapshot(
            mode=MODE_QUEUED,
            published=self._published,
            dispatched=self._dispatched,
            dropped=self._dropped,
            queue_depth=len(self._pending),
            dispatch_seconds_total=self._dispatch_seconds,
            queue_wait_seconds_total=self._queue_wait_seconds,
            subscribers=self._subscriber_reports(),
        )

    async def aclose(self) -> None:
        """Stop the drain task, delivering everything still queued first.

        Queued events are facts already accepted; dropping them at shutdown
        would make the stream's completeness depend on timing. Delivery here
        is synchronous and bounded by the queue capacity, so the flush cannot
        run away. Idempotent, and publishes arriving after it are counted as
        dropped rather than silently lost.
        """
        if self._closed:
            return
        self._closed = True
        self._wake.set()
        if self._task is not None:
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        self._drain_pending_now()

    def _ensure_draining(self) -> None:
        """Wake the drain task, creating it on the first publish inside a loop."""
        self._wake.set()
        if self._task is not None and not self._task.done():
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            # No loop yet. The event stays queued; the next publish made
            # inside a loop starts the drain, and the backlog leaves in order.
            return
        self._task = loop.create_task(self._drain(), name="event-dispatch")

    async def _drain(self) -> None:
        """Deliver queued events in order, forever, yielding periodically."""
        while not self._closed:
            await self._wake.wait()
            self._wake.clear()
            delivered = 0
            while self._pending:
                self._deliver_next()
                delivered += 1
                if delivered % _DRAIN_YIELD_INTERVAL == 0:
                    # A deep backlog must not hold the event loop: the crawl
                    # this stream describes is running on the same one.
                    await asyncio.sleep(0)

    def _drain_pending_now(self) -> None:
        """Deliver everything still queued, synchronously."""
        while self._pending:
            self._deliver_next()

    def _deliver_next(self) -> None:
        """Deliver the oldest queued event and record how long it waited."""
        event, queued_at = self._pending.popleft()
        self._queue_wait_seconds += time.perf_counter() - queued_at
        self._deliver(event)

    def __repr__(self) -> str:
        return (
            f"QueuedEventDispatcher(subscribers={len(self._states)}, "
            f"published={self._published}, queued={len(self._pending)}, "
            f"dropped={self._dropped})"
        )
