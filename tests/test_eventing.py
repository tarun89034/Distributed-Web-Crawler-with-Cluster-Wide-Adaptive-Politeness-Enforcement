"""Milestone 17 — Eventing & Observability.

Six groups: the two dispatch strategies, the three built-in subscribers, the
configuration, the crawl publishing end to end, and the boundaries that must
keep being true.

The dispatchers under test are always the production classes, driven by real
events. What is substituted is only what the crawl-loop suite already
substitutes — the network and the store — so the integration tests observe
the actual pipeline publishing into the actual dispatcher.
"""

import asyncio
from datetime import UTC, datetime

import pytest

from crawler.core.config import EventingConfig
from crawler.core.events import (
    DomainEvent,
    FetchFailed,
    URLDiscovered,
)
from crawler.core.exceptions import ConfigurationError, NetworkError
from crawler.core.interfaces import EventDispatcher, EventPublisher, EventSubscriber
from crawler.core.models import MODE_INLINE, MODE_QUEUED
from crawler.core.value_objects import URL
from crawler.infrastructure.messaging import (
    DiagnosticsSubscriber,
    InlineEventDispatcher,
    LoggingSubscriber,
    MetricsSubscriber,
    QueuedEventDispatcher,
)
from tests.crawl_support import FakeClock, FakeWeb, Harness, a_robots_config

ORIGIN = "https://example.com"
START = datetime(2026, 8, 6, 12, 0, 0, tzinfo=UTC)


def an_event(index: int = 0) -> URLDiscovered:
    """Return a small, distinct domain event."""
    return URLDiscovered(url=URL(f"{ORIGIN}/page-{index}"), depth=1)


class RecordingSubscriber:
    """Remembers every event it is handed, in order."""

    def __init__(self, name: str = "recording") -> None:
        self._name = name
        self.events: list[DomainEvent] = []

    @property
    def name(self) -> str:
        return self._name

    def handle(self, event: DomainEvent) -> None:
        self.events.append(event)

    def types(self) -> list[str]:
        """Return the type names observed, in delivery order."""
        return [type(event).__name__ for event in self.events]


class FailingSubscriber:
    """Raises on every event, which is the bug the dispatcher must contain."""

    name = "failing"

    def __init__(self) -> None:
        self.attempts = 0

    def handle(self, event: DomainEvent) -> None:
        self.attempts += 1
        raise RuntimeError("this subscriber is broken")


# ---------------------------------------------------------------------------
# 1. Inline dispatch
# ---------------------------------------------------------------------------


class TestInlineDispatch:
    """Delivery inside ``publish``, before it returns."""

    def test_publish_delivers_to_every_subscriber(self) -> None:
        first, second = RecordingSubscriber("first"), RecordingSubscriber("second")
        dispatcher = InlineEventDispatcher((first, second))
        event = an_event()
        dispatcher.publish(event)
        assert first.events == [event]
        assert second.events == [event]

    def test_delivery_happens_before_publish_returns(self) -> None:
        """The property tests and metric readers lean on."""
        subscriber = RecordingSubscriber()
        dispatcher = InlineEventDispatcher((subscriber,))
        dispatcher.publish(an_event())
        # No draining, no waiting: the subscriber has already seen it.
        assert len(subscriber.events) == 1

    def test_publication_order_is_delivery_order(self) -> None:
        subscriber = RecordingSubscriber()
        dispatcher = InlineEventDispatcher((subscriber,))
        events = [an_event(index) for index in range(20)]
        for event in events:
            dispatcher.publish(event)
        assert subscriber.events == events

    def test_subscribers_are_delivered_in_registration_order(self) -> None:
        order: list[str] = []

        class Ordered:
            def __init__(self, name: str) -> None:
                self.name = name

            def handle(self, event: DomainEvent) -> None:
                order.append(self.name)

        dispatcher = InlineEventDispatcher((Ordered("a"), Ordered("b"), Ordered("c")))
        dispatcher.publish(an_event())
        assert order == ["a", "b", "c"]

    def test_subscribe_adds_a_live_subscriber(self) -> None:
        dispatcher = InlineEventDispatcher()
        subscriber = RecordingSubscriber()
        dispatcher.publish(an_event(0))
        dispatcher.subscribe(subscriber)
        dispatcher.publish(an_event(1))
        assert subscriber.types() == ["URLDiscovered"]

    def test_unsubscribe_stops_delivery(self) -> None:
        subscriber = RecordingSubscriber()
        dispatcher = InlineEventDispatcher((subscriber,))
        dispatcher.publish(an_event(0))
        dispatcher.unsubscribe(subscriber)
        dispatcher.publish(an_event(1))
        assert len(subscriber.events) == 1

    def test_duplicate_subscription_is_refused(self) -> None:
        """A duplicate would count every event twice, silently."""
        subscriber = RecordingSubscriber()
        dispatcher = InlineEventDispatcher((subscriber,))
        with pytest.raises(ValueError, match="already registered"):
            dispatcher.subscribe(subscriber)

    def test_unsubscribing_a_stranger_is_refused(self) -> None:
        dispatcher = InlineEventDispatcher()
        with pytest.raises(ValueError, match="not registered"):
            dispatcher.unsubscribe(RecordingSubscriber())

    def test_a_failing_subscriber_does_not_reach_the_publisher(self) -> None:
        dispatcher = InlineEventDispatcher((FailingSubscriber(),))
        dispatcher.publish(an_event())  # must not raise

    def test_a_failing_subscriber_does_not_starve_the_others(self) -> None:
        """The isolation the whole design promises: one broken observer
        costs nobody else their view of the stream."""
        before, failing, after = (
            RecordingSubscriber("before"),
            FailingSubscriber(),
            RecordingSubscriber("after"),
        )
        dispatcher = InlineEventDispatcher((before, failing, after))
        for index in range(3):
            dispatcher.publish(an_event(index))
        assert len(before.events) == 3
        assert len(after.events) == 3
        assert failing.attempts == 3

    def test_failures_are_counted_per_subscriber(self) -> None:
        dispatcher = InlineEventDispatcher((FailingSubscriber(), RecordingSubscriber()))
        for index in range(5):
            dispatcher.publish(an_event(index))
        snapshot = dispatcher.snapshot()
        assert snapshot.subscriber_failures == 5
        failing = snapshot.subscriber("failing")
        healthy = snapshot.subscriber("recording")
        assert failing is not None and failing.failures == 5 and failing.handled == 0
        assert healthy is not None and healthy.failures == 0 and healthy.handled == 5

    def test_the_snapshot_counts_published_and_dispatched(self) -> None:
        dispatcher = InlineEventDispatcher((RecordingSubscriber(),))
        for index in range(7):
            dispatcher.publish(an_event(index))
        snapshot = dispatcher.snapshot()
        assert snapshot.mode == MODE_INLINE
        assert snapshot.published == 7
        assert snapshot.dispatched == 7
        assert snapshot.dropped == 0
        assert snapshot.queue_depth == 0

    def test_timing_accumulates(self) -> None:
        dispatcher = InlineEventDispatcher((RecordingSubscriber(),))
        dispatcher.publish(an_event())
        snapshot = dispatcher.snapshot()
        assert snapshot.dispatch_seconds_total >= 0.0
        report = snapshot.subscriber("recording")
        assert report is not None
        assert report.seconds_total >= 0.0
        assert report.deliveries == 1

    def test_publishing_with_no_subscribers_is_fine(self) -> None:
        dispatcher = InlineEventDispatcher()
        dispatcher.publish(an_event())
        assert dispatcher.snapshot().dispatched == 1

    @pytest.mark.asyncio
    async def test_aclose_is_a_no_op(self) -> None:
        dispatcher = InlineEventDispatcher((RecordingSubscriber(),))
        await dispatcher.aclose()
        dispatcher.publish(an_event())
        assert dispatcher.snapshot().published == 1


# ---------------------------------------------------------------------------
# 2. Queued dispatch
# ---------------------------------------------------------------------------


class TestQueuedDispatch:
    """Delivery decoupled from publication, in order, bounded."""

    @pytest.mark.asyncio
    async def test_publish_returns_before_delivery(self) -> None:
        subscriber = RecordingSubscriber()
        dispatcher = QueuedEventDispatcher((subscriber,), queue_capacity=64)
        dispatcher.publish(an_event())
        # Not delivered yet: the drain task has not had the loop.
        assert subscriber.events == []
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert len(subscriber.events) == 1
        await dispatcher.aclose()

    @pytest.mark.asyncio
    async def test_fifo_order_is_preserved(self) -> None:
        subscriber = RecordingSubscriber()
        dispatcher = QueuedEventDispatcher((subscriber,), queue_capacity=256)
        events = [an_event(index) for index in range(50)]
        for event in events:
            dispatcher.publish(event)
        await dispatcher.aclose()
        assert subscriber.events == events

    @pytest.mark.asyncio
    async def test_overflow_drops_the_newest_and_counts(self) -> None:
        """The queue never applies backpressure to the crawl it observes."""
        subscriber = RecordingSubscriber()
        dispatcher = QueuedEventDispatcher((subscriber,), queue_capacity=3)
        events = [an_event(index) for index in range(5)]
        for event in events:
            dispatcher.publish(event)
        # Publishing five into a capacity of three, before any drain: the
        # first three are kept, the last two dropped.
        assert dispatcher.dropped_total >= 2
        await dispatcher.aclose()
        assert subscriber.events == events[:3]
        snapshot = dispatcher.snapshot()
        assert snapshot.dropped == 2
        assert snapshot.published == 3

    @pytest.mark.asyncio
    async def test_aclose_delivers_the_backlog(self) -> None:
        """Accepted events are facts; shutdown must not silently discard them."""
        subscriber = RecordingSubscriber()
        dispatcher = QueuedEventDispatcher((subscriber,), queue_capacity=64)
        for index in range(10):
            dispatcher.publish(an_event(index))
        await dispatcher.aclose()
        assert len(subscriber.events) == 10
        assert dispatcher.snapshot().queue_depth == 0

    @pytest.mark.asyncio
    async def test_publish_after_aclose_is_dropped_and_counted(self) -> None:
        dispatcher = QueuedEventDispatcher((RecordingSubscriber(),), queue_capacity=8)
        await dispatcher.aclose()
        dispatcher.publish(an_event())
        assert dispatcher.snapshot().dropped == 1

    @pytest.mark.asyncio
    async def test_aclose_is_idempotent(self) -> None:
        dispatcher = QueuedEventDispatcher((), queue_capacity=8)
        dispatcher.publish(an_event())
        await dispatcher.aclose()
        await dispatcher.aclose()

    @pytest.mark.asyncio
    async def test_failure_isolation_holds_when_queued(self) -> None:
        healthy = RecordingSubscriber()
        dispatcher = QueuedEventDispatcher((FailingSubscriber(), healthy), queue_capacity=64)
        for index in range(4):
            dispatcher.publish(an_event(index))
        await dispatcher.aclose()
        assert len(healthy.events) == 4
        assert dispatcher.snapshot().subscriber_failures == 4

    @pytest.mark.asyncio
    async def test_the_snapshot_reports_the_queue(self) -> None:
        dispatcher = QueuedEventDispatcher((RecordingSubscriber(),), queue_capacity=64)
        for index in range(5):
            dispatcher.publish(an_event(index))
        snapshot = dispatcher.snapshot()
        assert snapshot.mode == MODE_QUEUED
        assert snapshot.published == 5
        assert snapshot.queue_depth == 5
        assert snapshot.dispatched == 0
        await dispatcher.aclose()
        drained = dispatcher.snapshot()
        assert drained.dispatched == 5
        assert drained.queue_depth == 0
        assert drained.queue_wait_seconds_total >= 0.0

    def test_events_published_before_any_loop_wait_in_order(self) -> None:
        """No running loop means no drain task — and no lost events."""
        subscriber = RecordingSubscriber()
        dispatcher = QueuedEventDispatcher((subscriber,), queue_capacity=64)
        dispatcher.publish(an_event(0))
        dispatcher.publish(an_event(1))
        assert subscriber.events == []
        assert dispatcher.queue_depth == 2

        async def drain() -> None:
            # The first publish inside a loop starts the drain, which
            # delivers the pre-loop backlog first.
            dispatcher.publish(an_event(2))
            await dispatcher.aclose()

        asyncio.run(drain())
        assert [event.url.value for event in subscriber.events] == [  # type: ignore[attr-defined]
            f"{ORIGIN}/page-0",
            f"{ORIGIN}/page-1",
            f"{ORIGIN}/page-2",
        ]

    @pytest.mark.asyncio
    async def test_a_zero_capacity_is_refused(self) -> None:
        with pytest.raises(ValueError, match="queue_capacity"):
            QueuedEventDispatcher((), queue_capacity=0)


# ---------------------------------------------------------------------------
# 3. The built-in subscribers
# ---------------------------------------------------------------------------


class TestMetricsSubscriber:
    def test_counts_by_event_type(self) -> None:
        subscriber = MetricsSubscriber()
        subscriber.handle(an_event())
        subscriber.handle(an_event())
        subscriber.handle(FetchFailed(url=URL(f"{ORIGIN}/x"), reason="boom", elapsed_seconds=0.1))
        assert subscriber.counts() == {"URLDiscovered": 2, "FetchFailed": 1}
        assert subscriber.total == 3
        assert subscriber.count_of("URLDiscovered") == 2
        assert subscriber.count_of("NeverSeen") == 0

    def test_the_counts_view_is_immutable(self) -> None:
        subscriber = MetricsSubscriber()
        subscriber.handle(an_event())
        with pytest.raises(TypeError):
            subscriber.counts()["URLDiscovered"] = 99  # type: ignore[index]


class TestLoggingSubscriber:
    def test_logs_each_event_on_the_stream_logger(self, caplog: pytest.LogCaptureFixture) -> None:
        subscriber = LoggingSubscriber()
        event = an_event()
        with caplog.at_level("DEBUG", logger="crawler.events.stream"):
            subscriber.handle(event)
        records = [record for record in caplog.records if record.name == "crawler.events.stream"]
        assert len(records) == 1
        assert records[0].event == "URLDiscovered"  # type: ignore[attr-defined]
        assert records[0].event_id == str(event.event_id)  # type: ignore[attr-defined]

    def test_is_quiet_at_ordinary_levels(self, caplog: pytest.LogCaptureFixture) -> None:
        """It must not double every INFO line of a normal deployment."""
        subscriber = LoggingSubscriber()
        with caplog.at_level("INFO", logger="crawler.events.stream"):
            subscriber.handle(an_event())
        assert not [r for r in caplog.records if r.name == "crawler.events.stream"]


class TestDiagnosticsSubscriber:
    def test_remembers_recent_events_in_order(self) -> None:
        subscriber = DiagnosticsSubscriber(capacity=16, clock=FakeClock(START))
        for index in range(3):
            subscriber.handle(an_event(index))
        recent = subscriber.recent()
        assert [entry.event_type for entry in recent] == ["URLDiscovered"] * 3

    def test_the_ring_is_bounded_and_keeps_the_newest(self) -> None:
        clock = FakeClock(START)
        subscriber = DiagnosticsSubscriber(capacity=3, clock=clock)
        events = [an_event(index) for index in range(5)]
        for event in events:
            subscriber.handle(event)
        held = subscriber.recent()
        assert len(held) == 3
        assert [entry.event_id for entry in held] == [event.event_id for event in events[2:]]

    def test_recent_can_be_limited(self) -> None:
        subscriber = DiagnosticsSubscriber(capacity=16, clock=FakeClock(START))
        events = [an_event(index) for index in range(5)]
        for event in events:
            subscriber.handle(event)
        newest_two = subscriber.recent(limit=2)
        assert [entry.event_id for entry in newest_two] == [e.event_id for e in events[3:]]

    def test_concerning_events_are_counted_beyond_the_ring(self) -> None:
        """The ring bounds memory; the counts must not forget a fault."""
        subscriber = DiagnosticsSubscriber(capacity=2, clock=FakeClock(START))
        for _ in range(10):
            subscriber.handle(
                FetchFailed(url=URL(f"{ORIGIN}/x"), reason="boom", elapsed_seconds=0.1)
            )
        assert subscriber.concerning_counts() == {"FetchFailed": 10}
        assert subscriber.concerning_total == 10
        assert len(subscriber.recent()) == 2

    def test_ordinary_events_are_not_concerning(self) -> None:
        subscriber = DiagnosticsSubscriber(clock=FakeClock(START))
        subscriber.handle(an_event())
        assert subscriber.concerning_total == 0

    def test_last_event_time_comes_from_the_injected_clock(self) -> None:
        clock = FakeClock(START)
        subscriber = DiagnosticsSubscriber(clock=clock)
        assert subscriber.last_event_at() is None
        clock.advance(10)
        subscriber.handle(an_event())
        stamped = subscriber.last_event_at()
        assert stamped is not None
        assert (stamped - START).total_seconds() == 10

    def test_a_zero_capacity_is_refused(self) -> None:
        with pytest.raises(ValueError, match="capacity"):
            DiagnosticsSubscriber(capacity=0)


# ---------------------------------------------------------------------------
# 4. Configuration
# ---------------------------------------------------------------------------


class TestConfiguration:
    def test_defaults(self) -> None:
        config = EventingConfig()
        assert config.enabled is True
        assert config.asynchronous is False
        assert config.queue_capacity == 4096
        assert config.any_subscriber is True

    def test_a_zero_queue_is_refused(self) -> None:
        with pytest.raises(ConfigurationError, match="queue_capacity"):
            EventingConfig(queue_capacity=0)

    def test_the_loader_reads_every_setting(self) -> None:
        from crawler.core.config import ConfigLoader, MappingConfigSource

        config = ConfigLoader(
            MappingConfigSource(
                {
                    "CRAWLER_EVENTS_ENABLED": "true",
                    "CRAWLER_EVENTS_ASYNC": "true",
                    "CRAWLER_EVENTS_QUEUE_CAPACITY": "128",
                    "CRAWLER_EVENTS_METRICS": "false",
                    "CRAWLER_EVENTS_LOGGING": "false",
                    "CRAWLER_EVENTS_DIAGNOSTICS": "false",
                }
            )
        ).load()
        assert config.eventing.asynchronous is True
        assert config.eventing.queue_capacity == 128
        assert config.eventing.any_subscriber is False

    def test_the_composition_root_wires_by_configuration(self) -> None:
        """Enabled → a dispatcher; disabled → nothing; async → queued."""
        from crawler.bootstrap.composition import CompositionRoot
        from crawler.core.config import ConfigLoader, MappingConfigSource

        def a_root(**env: str) -> CompositionRoot:
            return CompositionRoot(ConfigLoader(MappingConfigSource(env)).load())

        assert isinstance(a_root().event_dispatcher, InlineEventDispatcher)
        assert isinstance(
            a_root(CRAWLER_EVENTS_ASYNC="true").event_dispatcher, QueuedEventDispatcher
        )
        assert a_root(CRAWLER_EVENTS_ENABLED="false").event_dispatcher is None
        assert a_root(CRAWLER_EVENTS_ENABLED="false").metrics_subscriber_if_enabled() is None

    def test_disabled_subscribers_are_not_built(self) -> None:
        from crawler.bootstrap.composition import CompositionRoot
        from crawler.core.config import ConfigLoader, MappingConfigSource

        root = CompositionRoot(
            ConfigLoader(MappingConfigSource({"CRAWLER_EVENTS_METRICS": "false"})).load()
        )
        assert root.metrics_subscriber_if_enabled() is None
        assert root.diagnostics_subscriber_if_enabled() is not None
        dispatcher = root.event_dispatcher
        assert dispatcher is not None
        assert dispatcher.subscriber_count == 2  # logging + diagnostics


# ---------------------------------------------------------------------------
# 5. The crawl, publishing end to end
# ---------------------------------------------------------------------------


class TestCrawlPublishing:
    """The actual pipeline, publishing into the actual dispatcher."""

    @staticmethod
    def a_dispatcher(*extra: EventSubscriber) -> tuple[InlineEventDispatcher, MetricsSubscriber]:
        counter = MetricsSubscriber()
        return InlineEventDispatcher((counter, *extra)), counter

    @pytest.mark.asyncio
    async def test_a_crawl_produces_the_expected_event_types(self) -> None:
        dispatcher, counter = self.a_dispatcher()
        web = FakeWeb()
        web.add(f"{ORIGIN}/a", [f"{ORIGIN}/b"]).add(f"{ORIGIN}/b")
        harness = Harness(web, events=dispatcher)
        await harness.seed(f"{ORIGIN}/a")
        await harness.drain()

        counts = counter.counts()
        # Two pages fetched and parsed; one link discovered, accepted, queued.
        assert counts["FetchCompleted"] == 2
        assert counts["ParseCompleted"] == 2
        assert counts["URLDiscovered"] == 1
        assert counts["URLAccepted"] >= 1
        assert counts["URLQueued"] == 2  # the seed and the discovery
        assert counts["URLDequeued"] == 2

    @pytest.mark.asyncio
    async def test_ordering_within_one_iteration_tells_the_crawl_story(self) -> None:
        """The exact sequence one iteration publishes, pinned in full.

        The guarantee the milestone makes: within a single crawl iteration the
        stream reads as the iteration actually happened. Asserted as the whole
        sequence rather than as a handful of pairwise orderings, because a
        partial assertion is exactly how the documented order came to disagree
        with the real one — deduplication runs over the whole page *before*
        the per-link placement loop, so ``URLAccepted`` precedes
        ``URLDiscovered`` rather than following it.
        """
        recorder = RecordingSubscriber()
        dispatcher = InlineEventDispatcher((recorder,))
        web = FakeWeb()
        web.add(f"{ORIGIN}/a", [f"{ORIGIN}/b"]).add(f"{ORIGIN}/b")
        harness = Harness(web, events=dispatcher)
        await harness.seed(f"{ORIGIN}/a")

        recorder.events.clear()  # drop the seeding events; the iteration is the subject
        await harness.service.crawl_once()

        assert recorder.types() == [
            "URLDequeued",
            "FetchCompleted",
            "ParseCompleted",
            "URLAccepted",
            "URLDiscovered",
            "URLQueued",
        ]

    @pytest.mark.asyncio
    async def test_seeding_publishes_acceptance_then_queueing(self) -> None:
        recorder = RecordingSubscriber()
        dispatcher = InlineEventDispatcher((recorder,))
        harness = Harness(FakeWeb().add(f"{ORIGIN}/a"), events=dispatcher)
        await harness.seed(f"{ORIGIN}/a")
        assert recorder.types() == ["URLAccepted", "URLQueued"]

    @pytest.mark.asyncio
    async def test_a_denial_produces_exactly_one_event(self) -> None:
        """One denial, one event, and the log record carries its id.

        The robots policy counts denials and constructs no event; the service
        constructs, publishes, and logs the single authoritative one. Two
        events per denial — which is what happens if the policy builds one for
        its own log line — would give the stream and the log two different ids
        for one fact, and nothing could correlate them.
        """
        recorder = RecordingSubscriber()
        dispatcher = InlineEventDispatcher((recorder,))
        web = FakeWeb().add_robots(ORIGIN, "User-agent: *\nDisallow: /")
        web.add(f"{ORIGIN}/start")
        harness = Harness(web, events=dispatcher, robots=a_robots_config())
        await harness.seed(f"{ORIGIN}/start")
        recorder.events.clear()
        await harness.service.crawl_once()

        denials = [event for event in recorder.events if type(event).__name__ == "RobotsDenied"]
        assert len(denials) == 1

    @pytest.mark.asyncio
    async def test_the_denial_log_record_shares_the_published_event_id(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        recorder = RecordingSubscriber()
        dispatcher = InlineEventDispatcher((recorder,))
        web = FakeWeb().add_robots(ORIGIN, "User-agent: *\nDisallow: /")
        web.add(f"{ORIGIN}/start")
        harness = Harness(web, events=dispatcher, robots=a_robots_config())
        await harness.seed(f"{ORIGIN}/start")
        recorder.events.clear()
        with caplog.at_level("INFO", logger="crawler.application.services.crawler_service"):
            await harness.service.crawl_once()

        published = next(
            event for event in recorder.events if type(event).__name__ == "RobotsDenied"
        )
        logged = [
            record for record in caplog.records if getattr(record, "event", None) == "RobotsDenied"
        ]
        assert len(logged) == 1
        assert logged[0].event_id == str(published.event_id)  # type: ignore[attr-defined]

    @pytest.mark.asyncio
    async def test_a_fetch_failure_is_published(self) -> None:
        dispatcher, counter = self.a_dispatcher()
        web = FakeWeb().add(f"{ORIGIN}/broken")
        harness = Harness(
            web,
            events=dispatcher,
            fetch_errors={f"{ORIGIN}/broken": NetworkError("connection refused")},
        )
        await harness.seed(f"{ORIGIN}/broken")
        await harness.drain()
        assert counter.count_of("FetchFailed") == 1
        assert counter.count_of("FetchCompleted") == 0

    @pytest.mark.asyncio
    async def test_a_robots_denial_is_published(self) -> None:
        dispatcher, counter = self.a_dispatcher()
        web = FakeWeb().add_robots(ORIGIN, "User-agent: *\nDisallow: /")
        web.add(f"{ORIGIN}/start")
        harness = Harness(web, events=dispatcher, robots=a_robots_config())
        await harness.seed(f"{ORIGIN}/start")
        await harness.drain()
        assert counter.count_of("RobotsDenied") == 1
        assert counter.count_of("FetchCompleted") == 0

    @pytest.mark.asyncio
    async def test_a_failing_subscriber_does_not_stop_the_crawl(self) -> None:
        """The spec's central promise, at the whole-crawl scale."""
        failing = FailingSubscriber()
        dispatcher, counter = self.a_dispatcher(failing)
        web = FakeWeb()
        web.add(f"{ORIGIN}/a", [f"{ORIGIN}/b"]).add(f"{ORIGIN}/b")
        harness = Harness(web, events=dispatcher)
        await harness.seed(f"{ORIGIN}/a")
        fetched = await harness.drain()

        assert sorted(url for url in fetched) == [f"{ORIGIN}/a", f"{ORIGIN}/b"]
        assert failing.attempts > 0
        assert counter.count_of("FetchCompleted") == 2
        assert dispatcher.snapshot().subscriber_failures == failing.attempts

    @pytest.mark.asyncio
    async def test_no_publisher_means_no_events_and_the_same_crawl(self) -> None:
        """The control case: eventing off changes nothing but the stream."""
        web = FakeWeb()
        web.add(f"{ORIGIN}/a", [f"{ORIGIN}/b"]).add(f"{ORIGIN}/b")
        harness = Harness(web, events=None)
        await harness.seed(f"{ORIGIN}/a")
        fetched = await harness.drain()
        assert sorted(fetched) == [f"{ORIGIN}/a", f"{ORIGIN}/b"]

    @pytest.mark.asyncio
    async def test_queued_dispatch_carries_the_same_stream(self) -> None:
        """Same crawl, same counts — only the delivery timing differs."""
        counter = MetricsSubscriber()
        dispatcher = QueuedEventDispatcher((counter,), queue_capacity=1024)
        web = FakeWeb()
        web.add(f"{ORIGIN}/a", [f"{ORIGIN}/b"]).add(f"{ORIGIN}/b")
        harness = Harness(web, events=dispatcher)
        await harness.seed(f"{ORIGIN}/a")
        await harness.drain()
        await dispatcher.aclose()

        counts = counter.counts()
        assert counts["FetchCompleted"] == 2
        assert counts["URLDequeued"] == 2
        snapshot = dispatcher.snapshot()
        assert snapshot.published == snapshot.dispatched
        assert snapshot.dropped == 0

    @pytest.mark.asyncio
    async def test_the_diagnostics_recorder_sees_the_crawl(self) -> None:
        recorder = DiagnosticsSubscriber(clock=FakeClock(START))
        dispatcher = InlineEventDispatcher((recorder,))
        web = FakeWeb().add(f"{ORIGIN}/broken")
        harness = Harness(
            web,
            events=dispatcher,
            fetch_errors={f"{ORIGIN}/broken": NetworkError("connection refused")},
        )
        await harness.seed(f"{ORIGIN}/broken")
        await harness.drain()
        assert recorder.concerning_counts().get("FetchFailed") == 1
        assert recorder.recent()[-1].event_type in {"FetchFailed", "URLDequeued"}


# ---------------------------------------------------------------------------
# 6. Architecture — the boundaries this milestone must not have moved
# ---------------------------------------------------------------------------


class TestArchitecture:
    """Guards. Each one fails the build if a boundary is crossed later."""

    def test_the_application_layer_never_names_a_dispatcher(self) -> None:
        """Services publish through the port; wiring is the root's business."""
        from pathlib import Path

        import crawler.application as application

        root = Path(application.__file__).parent
        for path in root.rglob("*.py"):
            source = path.read_text(encoding="utf-8")
            for forbidden in (
                "infrastructure.messaging",
                "InlineEventDispatcher",
                "QueuedEventDispatcher",
                "MetricsSubscriber",
                "LoggingSubscriber",
                "DiagnosticsSubscriber",
            ):
                assert forbidden not in source, f"{path.name} names {forbidden!r}"

    def test_the_application_layer_never_subscribes(self) -> None:
        """Subscription is composition; a service that subscribes is a second root."""
        from pathlib import Path

        import crawler.application as application

        root = Path(application.__file__).parent
        for path in root.rglob("*.py"):
            source = path.read_text(encoding="utf-8")
            assert ".subscribe(" not in source, f"{path.name} subscribes"
            assert "EventSubscriber" not in source, f"{path.name} names the subscriber port"

    def test_core_owns_the_event_definitions_and_nothing_else_does(self) -> None:
        from pathlib import Path

        import crawler.infrastructure.messaging as messaging

        root = Path(messaging.__file__).parent
        for path in root.rglob("*.py"):
            source = path.read_text(encoding="utf-8")
            assert "class " not in source or "DomainEvent)" not in source.replace(
                "DomainEvent) -> None", ""
            ), f"{path.name} defines an event subclass; definitions belong in core"

    def test_the_messaging_package_never_imports_application(self) -> None:
        """Subscribers observe; a subscriber that imported a service could act."""
        from pathlib import Path

        import crawler.infrastructure.messaging as messaging

        root = Path(messaging.__file__).parent
        for path in root.rglob("*.py"):
            source = path.read_text(encoding="utf-8")
            assert "crawler.application" not in source, f"{path.name} imports application"

    def test_the_eventing_port_is_synchronous(self) -> None:
        """A sync signature is the structural guarantee that no publish site
        can introduce a suspension point into a path that must not have one."""
        import inspect

        from crawler.core.interfaces import eventing

        assert "async def" not in inspect.getsource(eventing)

    def test_the_dispatchers_satisfy_the_ports(self) -> None:
        inline: EventDispatcher = InlineEventDispatcher()
        queued: EventDispatcher = QueuedEventDispatcher((), queue_capacity=8)
        publisher: EventPublisher = inline
        assert publisher is not None and queued is not None

    def test_the_builtin_subscribers_satisfy_the_port(self) -> None:
        subscribers: list[EventSubscriber] = [
            MetricsSubscriber(),
            LoggingSubscriber(),
            DiagnosticsSubscriber(),
        ]
        assert [subscriber.name for subscriber in subscribers] == [
            "metrics",
            "logging",
            "diagnostics",
        ]

    def test_every_publishing_service_takes_the_port_optionally(self) -> None:
        """Eventing off must mean absent machinery, not permissive machinery."""
        import inspect

        from crawler.application.services import (
            CrawlerService,
            DeduplicationService,
            FailureDetector,
            ForwardingService,
            HeartbeatPublisher,
            MembershipMonitor,
            OwnershipRebuilder,
            RoutingService,
            SchedulerService,
        )

        for service in (
            CrawlerService,
            DeduplicationService,
            FailureDetector,
            ForwardingService,
            HeartbeatPublisher,
            MembershipMonitor,
            OwnershipRebuilder,
            RoutingService,
            SchedulerService,
        ):
            parameter = inspect.signature(service.__init__).parameters.get("events")
            assert parameter is not None, f"{service.__name__} takes no events"
            assert parameter.default is None, f"{service.__name__} requires events"

    def test_publishing_stays_outside_the_inspect_to_consume_window(self) -> None:
        """In `dispatch_next`, nothing is published between peek and take."""
        import inspect

        from crawler.application.services.scheduler_service import SchedulerService

        source = inspect.getsource(SchedulerService.dispatch_next)
        peek = source.index("peek_candidates")
        take = source.index("frontier.take")
        window = source[peek:take]
        assert "_publish" not in window and "publish(" not in window
