"""Immutable views of what the event dispatcher has done.

Snapshots in chapter 6's sense: a point-in-time observation of a subsystem's
own counters, replaced by a newer one rather than mutated, safe to log and
expose because nothing in the dispatch path reads one back.
"""

from dataclasses import dataclass
from typing import Final

#: Delivery happens inside ``publish``, before it returns.
MODE_INLINE: Final = "inline"

#: Delivery happens after ``publish`` returns, from a queue, in order.
MODE_QUEUED: Final = "queued"


@dataclass(frozen=True, slots=True, kw_only=True)
class SubscriberReport:
    """What one subscriber has been given, and what it did with it.

    Attributes:
        name: The subscriber's stable identifier.
        handled: Events it processed without raising.
        failures: Events it raised on. Counted per event, so one persistently
            broken subscriber shows a count climbing in step with the stream —
            which is the signature that tells it apart from a one-off.
        seconds_total: Wall-clock time spent inside its ``handle``, summed.
            A counter rather than a mean, so a scraper can differentiate it
            and pick its own window.
    """

    name: str
    handled: int = 0
    failures: int = 0
    seconds_total: float = 0.0

    @property
    def deliveries(self) -> int:
        """Events delivered to this subscriber, however they went."""
        return self.handled + self.failures

    @property
    def mean_seconds(self) -> float | None:
        """Mean time per delivery, or ``None`` before any delivery."""
        if self.deliveries == 0:
            return None
        return self.seconds_total / self.deliveries


@dataclass(frozen=True, slots=True, kw_only=True)
class EventDispatchSnapshot:
    """The dispatcher's counters, as of one instant.

    ``published`` and ``dispatched`` are deliberately two numbers. Inline they
    move together; queued, the gap between them is the backlog, and a gap that
    grows is the single most useful thing this snapshot can show — it means
    subscribers are falling behind the crawl, which is precisely the condition
    the queue exists to absorb and the operator needs to see.

    Attributes:
        mode: :data:`MODE_INLINE` or :data:`MODE_QUEUED`.
        published: Events accepted from publishers.
        dispatched: Events delivered to the subscriber list.
        dropped: Events discarded because the queue was full or the
            dispatcher was closed. Always zero inline — an inline dispatcher
            has nowhere to drop from.
        queue_depth: Events accepted and not yet delivered. Always zero
            inline. The one figure here that can go down.
        dispatch_seconds_total: Wall-clock time spent delivering, across all
            subscribers, summed.
        queue_wait_seconds_total: Time events spent queued before delivery,
            summed. Zero inline, where there is no queue to wait in.
        subscribers: One report per registered subscriber, in delivery order.
    """

    mode: str
    published: int = 0
    dispatched: int = 0
    dropped: int = 0
    queue_depth: int = 0
    dispatch_seconds_total: float = 0.0
    queue_wait_seconds_total: float = 0.0
    subscribers: tuple[SubscriberReport, ...] = ()

    @property
    def subscriber_failures(self) -> int:
        """Deliveries any subscriber raised on, summed across all of them."""
        return sum(report.failures for report in self.subscribers)

    @property
    def mean_dispatch_seconds(self) -> float | None:
        """Mean delivery time per event, or ``None`` before any dispatch."""
        if self.dispatched == 0:
            return None
        return self.dispatch_seconds_total / self.dispatched

    def subscriber(self, name: str) -> SubscriberReport | None:
        """Return the report for ``name``, or ``None`` if it is not registered."""
        for report in self.subscribers:
            if report.name == name:
                return report
        return None

    def summary(self) -> str:
        """Return a one-line rendering, for a log or a terminal."""
        return (
            f"{self.mode}: {self.published} published, {self.dispatched} dispatched, "
            f"{self.dropped} dropped, {self.subscriber_failures} subscriber failure(s), "
            f"{len(self.subscribers)} subscriber(s)"
        )
