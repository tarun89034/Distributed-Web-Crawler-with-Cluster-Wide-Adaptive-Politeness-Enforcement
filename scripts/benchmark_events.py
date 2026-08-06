"""Benchmark what publishing domain events costs the crawl.

Milestone 17 put a ``publish`` call at every event-construction site in the
application layer — roughly ten per completed crawl iteration. Everything
below answers whether that was affordable, per *publish*, because that is the
unit the crawl pays in.

Four things are measured:

- **Inline publish**, by subscriber count. The regression guard: this is the
  cost paid at the publish site itself, in the middle of orchestration, and
  the number that a future subscriber must be judged against.
- **Queued publish**, enqueue only. What the crawl pays when delivery is
  deferred — an append and a wake, whatever the subscribers cost later.
- **Queued end-to-end throughput**, events through the drain task to
  delivery. What the background half can sustain, and therefore the publish
  rate above which a backlog forms.
- **A failing subscriber**, because containment is on the delivery path:
  every failure is a caught exception, and the cost of catching must be paid
  by the broken subscriber's deployment, not feared by everyone else's.

Dependency-free and offline: ``time.perf_counter``, real dispatchers, real
subscribers, real events. No Redis, no sockets, no network.

Run with::

    uv run python scripts/benchmark_events.py
"""

import asyncio
import logging
import time
from datetime import UTC, datetime
from typing import Final

from crawler.core.config import LogFormat, LoggingConfig
from crawler.core.events import DomainEvent, URLDiscovered
from crawler.core.logging import configure_logging, get_logger
from crawler.core.value_objects import URL
from crawler.infrastructure.messaging import (
    DiagnosticsSubscriber,
    InlineEventDispatcher,
    LoggingSubscriber,
    MetricsSubscriber,
    QueuedEventDispatcher,
)

#: Events pushed through each timed measurement.
PUBLISH_SAMPLES: Final = 100_000

#: Queue capacity for the throughput run — deep enough that the measurement
#: is of dispatch, not of the drop path.
THROUGHPUT_CAPACITY: Final = 200_000

NOW: Final = datetime(2026, 8, 6, 12, 0, 0, tzinfo=UTC)

_logger = get_logger("benchmark.events")


def a_clock() -> datetime:
    """Return a fixed instant; the benchmark measures work, not wall time."""
    return NOW


def events(count: int) -> list[DomainEvent]:
    """Return ``count`` distinct events, built ahead so construction is not timed."""
    return [
        URLDiscovered(url=URL(f"https://site{index % 997}.example/path/{index}"), depth=1)
        for index in range(count)
    ]


class FailingSubscriber:
    """Raises on every event — the contained-failure worst case."""

    name = "failing"

    def handle(self, event: DomainEvent) -> None:
        """Fail, every time."""
        raise RuntimeError("broken on purpose")


def builtin_subscribers() -> tuple[MetricsSubscriber, LoggingSubscriber, DiagnosticsSubscriber]:
    """Return the three production subscribers, as the default wiring builds them."""
    return (
        MetricsSubscriber(),
        LoggingSubscriber(),
        DiagnosticsSubscriber(clock=a_clock),
    )


def measure_inline() -> None:
    """Time an inline publish, by subscriber count.

    **The regression guard.** This cost is paid at the publish site, roughly
    ten times per crawl iteration; if it rises materially, a subscriber has
    started doing work that belongs on the queued path — or worse, I/O.
    """
    work = events(PUBLISH_SAMPLES)
    for label, subscribers in (
        ("none", ()),
        ("metrics only", (MetricsSubscriber(),)),
        ("all three built-in", builtin_subscribers()),
    ):
        dispatcher = InlineEventDispatcher(tuple(subscribers))
        started = time.perf_counter()
        for event in work:
            dispatcher.publish(event)
        elapsed = (time.perf_counter() - started) / len(work)
        _logger.info(
            "inline publish",
            extra={
                "subscribers": label,
                "samples": len(work),
                "per_publish_us": round(elapsed * 1_000_000, 3),
                "publishes_per_second": round(1 / elapsed),
            },
        )


def measure_queued_enqueue() -> None:
    """Time the enqueue half of a queued publish — what the crawl itself pays."""
    work = events(PUBLISH_SAMPLES)
    dispatcher = QueuedEventDispatcher(builtin_subscribers(), queue_capacity=THROUGHPUT_CAPACITY)
    started = time.perf_counter()
    for event in work:
        dispatcher.publish(event)
    elapsed = (time.perf_counter() - started) / len(work)
    _logger.info(
        "queued publish (enqueue only, no loop running)",
        extra={
            "samples": len(work),
            "per_publish_us": round(elapsed * 1_000_000, 3),
            "queued": dispatcher.queue_depth,
        },
    )


async def measure_queued_throughput() -> None:
    """Time the whole queued path: publish, drain, deliver.

    The delivery rate is the ceiling on sustainable publish rate — above it a
    backlog forms and, at the queue bound, events start dropping. The point
    of the figure is that it sits orders of magnitude above any real crawl's
    event rate.
    """
    work = events(PUBLISH_SAMPLES)
    dispatcher = QueuedEventDispatcher(builtin_subscribers(), queue_capacity=THROUGHPUT_CAPACITY)
    started = time.perf_counter()
    for event in work:
        dispatcher.publish(event)
    await dispatcher.aclose()  # delivers the entire backlog
    elapsed = time.perf_counter() - started
    snapshot = dispatcher.snapshot()
    _logger.info(
        "queued end-to-end",
        extra={
            "samples": len(work),
            "dispatched": snapshot.dispatched,
            "dropped": snapshot.dropped,
            "events_per_second": round(len(work) / elapsed),
            "per_event_us": round(elapsed * 1_000_000 / len(work), 3),
            "mean_queue_wait_us": round(
                snapshot.queue_wait_seconds_total * 1_000_000 / max(snapshot.dispatched, 1), 2
            ),
        },
    )


def measure_contained_failure() -> None:
    """Time delivery to a subscriber that raises on every event."""
    work = events(PUBLISH_SAMPLES // 10)
    dispatcher = InlineEventDispatcher((FailingSubscriber(), MetricsSubscriber()))
    started = time.perf_counter()
    for event in work:
        dispatcher.publish(event)
    elapsed = (time.perf_counter() - started) / len(work)
    snapshot = dispatcher.snapshot()
    healthy = snapshot.subscriber("metrics")
    _logger.info(
        "inline publish with a permanently failing subscriber",
        extra={
            "samples": len(work),
            "per_publish_us": round(elapsed * 1_000_000, 3),
            "failures_contained": snapshot.subscriber_failures,
            "healthy_subscriber_saw": healthy.handled if healthy is not None else 0,
        },
    )


async def main() -> None:
    """Run every measurement."""
    configure_logging(LoggingConfig(level="INFO", format=LogFormat.JSON))
    # The dispatcher reports a failing subscriber's first failure with a full
    # traceback, and the failure benchmark would print it mid-report.
    logging.getLogger("crawler.infrastructure.messaging.dispatcher").setLevel(logging.CRITICAL)

    _logger.info("event dispatch benchmark")
    _logger.info("-- the cost paid at the publish site --")
    measure_inline()
    measure_queued_enqueue()
    _logger.info("-- the background half --")
    await measure_queued_throughput()
    _logger.info("-- failure containment --")
    measure_contained_failure()
    _logger.info("event dispatch benchmark complete")


if __name__ == "__main__":
    asyncio.run(main())
