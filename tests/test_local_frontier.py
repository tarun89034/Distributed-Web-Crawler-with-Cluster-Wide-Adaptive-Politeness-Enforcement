"""Tests for the local frontier: ordering, ageing, backpressure, metrics."""

from datetime import UTC, datetime, timedelta

import pytest

from crawler.core.config import FrontierConfig
from crawler.core.domain import CrawlPriority
from crawler.core.exceptions import CrawlerError, FrontierError, FrontierFullError
from crawler.core.models import QueueEntry
from crawler.core.value_objects import URL
from crawler.infrastructure.scheduling import LocalFrontier

START = datetime(2026, 8, 4, 12, 0, 0, tzinfo=UTC)


class FakeClock:
    """A clock that only moves when a test says so."""

    def __init__(self, start: datetime = START) -> None:
        self.now = start

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


def a_frontier(
    *,
    max_size: int = 1_000,
    aging_interval: int = 100,
    clock: FakeClock | None = None,
) -> LocalFrontier:
    return LocalFrontier(
        FrontierConfig(max_size=max_size, aging_interval_cycles=aging_interval),
        clock=clock,
    )


def an_entry(
    name: str,
    priority: CrawlPriority = CrawlPriority.NORMAL,
    *,
    depth: int = 0,
) -> QueueEntry:
    return QueueEntry(
        url=URL(f"https://example.com/{name}"),
        depth=depth,
        discovered_at=START,
        priority=priority,
    )


async def drain(frontier: LocalFrontier, count: int) -> list[str]:
    """Dequeue ``count`` entries and return their path segments."""
    names: list[str] = []
    for _ in range(count):
        entry = await frontier.dequeue()
        if entry is None:
            break
        names.append(entry.url.value.rsplit("/", 1)[-1])
    return names


class TestBasicOperations:
    async def test_starts_empty(self) -> None:
        frontier = a_frontier()
        assert await frontier.size() == 0
        assert await frontier.empty() is True
        assert await frontier.dequeue() is None
        assert await frontier.peek() is None

    async def test_enqueue_then_dequeue_returns_the_entry(self) -> None:
        frontier = a_frontier()
        entry = an_entry("a")
        await frontier.enqueue(entry)
        assert await frontier.size() == 1
        assert await frontier.empty() is False
        assert await frontier.dequeue() == entry
        assert await frontier.empty() is True

    async def test_peek_does_not_consume(self) -> None:
        frontier = a_frontier()
        await frontier.enqueue(an_entry("a"))
        assert await frontier.peek() is not None
        assert await frontier.size() == 1
        assert await frontier.peek() == await frontier.peek()

    async def test_peek_does_not_advance_scheduling(self) -> None:
        # Peeking must not accrue ageing, or observing the queue would
        # change what it returns.
        frontier = a_frontier(aging_interval=2)
        await frontier.enqueue(an_entry("low", CrawlPriority.LOW))
        await frontier.enqueue(an_entry("high", CrawlPriority.HIGH))
        for _ in range(10):
            assert await frontier.peek() == await frontier.peek()
        assert await drain(frontier, 2) == ["high", "low"]

    async def test_clear_discards_everything(self) -> None:
        frontier = a_frontier()
        for index in range(5):
            await frontier.enqueue(an_entry(str(index)))
        await frontier.clear()
        assert await frontier.size() == 0
        assert await frontier.dequeue() is None

    async def test_frontier_is_reusable_after_clear(self) -> None:
        frontier = a_frontier()
        await frontier.enqueue(an_entry("a"))
        await frontier.clear()
        await frontier.enqueue(an_entry("b"))
        assert await drain(frontier, 1) == ["b"]

    def test_repr_reports_shape(self) -> None:
        assert "capacity=1000" in repr(a_frontier())


class TestFifoWithinPriority:
    async def test_equal_priority_dequeues_in_arrival_order(self) -> None:
        frontier = a_frontier()
        for index in range(10):
            await frontier.enqueue(an_entry(f"n{index}"))
        assert await drain(frontier, 10) == [f"n{index}" for index in range(10)]

    @pytest.mark.parametrize("priority", list(CrawlPriority))
    async def test_fifo_holds_for_every_priority(self, priority: CrawlPriority) -> None:
        frontier = a_frontier()
        for index in range(5):
            await frontier.enqueue(an_entry(f"p{index}", priority))
        assert await drain(frontier, 5) == [f"p{index}" for index in range(5)]

    async def test_interleaved_arrivals_keep_per_priority_order(self) -> None:
        frontier = a_frontier()
        await frontier.enqueue(an_entry("h1", CrawlPriority.HIGH))
        await frontier.enqueue(an_entry("n1", CrawlPriority.NORMAL))
        await frontier.enqueue(an_entry("h2", CrawlPriority.HIGH))
        await frontier.enqueue(an_entry("n2", CrawlPriority.NORMAL))
        assert await drain(frontier, 4) == ["h1", "h2", "n1", "n2"]


class TestPriorityOrdering:
    async def test_high_precedes_normal_precedes_low(self) -> None:
        frontier = a_frontier()
        await frontier.enqueue(an_entry("low", CrawlPriority.LOW))
        await frontier.enqueue(an_entry("normal", CrawlPriority.NORMAL))
        await frontier.enqueue(an_entry("high", CrawlPriority.HIGH))
        assert await drain(frontier, 3) == ["high", "normal", "low"]

    async def test_priority_beats_arrival_order(self) -> None:
        frontier = a_frontier()
        await frontier.enqueue(an_entry("first", CrawlPriority.LOW))
        await frontier.enqueue(an_entry("second", CrawlPriority.HIGH))
        assert await drain(frontier, 1) == ["second"]

    async def test_peek_reports_the_highest_priority_entry(self) -> None:
        frontier = a_frontier()
        await frontier.enqueue(an_entry("low", CrawlPriority.LOW))
        await frontier.enqueue(an_entry("high", CrawlPriority.HIGH))
        peeked = await frontier.peek()
        assert peeked is not None
        assert peeked.priority is CrawlPriority.HIGH


class TestDeterministicAgeing:
    def test_effective_priority_formula(self) -> None:
        frontier = a_frontier(aging_interval=10)
        # LOW promotes to NORMAL after one interval, HIGH after two, and
        # never past HIGH.
        assert frontier.effective_priority(CrawlPriority.LOW, 0) is CrawlPriority.LOW
        assert frontier.effective_priority(CrawlPriority.LOW, 9) is CrawlPriority.LOW
        assert frontier.effective_priority(CrawlPriority.LOW, 10) is CrawlPriority.NORMAL
        assert frontier.effective_priority(CrawlPriority.LOW, 20) is CrawlPriority.HIGH
        assert frontier.effective_priority(CrawlPriority.LOW, 10_000) is CrawlPriority.HIGH

    def test_high_priority_cannot_promote_further(self) -> None:
        frontier = a_frontier(aging_interval=1)
        assert frontier.effective_priority(CrawlPriority.HIGH, 500) is CrawlPriority.HIGH

    async def test_low_priority_eventually_runs_under_continuous_high_load(self) -> None:
        # The starvation scenario: HIGH arrives faster than it is drained.
        frontier = a_frontier(aging_interval=5, max_size=10_000)
        await frontier.enqueue(an_entry("starved", CrawlPriority.LOW))

        dispatched: list[str] = []
        for index in range(60):
            await frontier.enqueue(an_entry(f"h{index}", CrawlPriority.HIGH))
            entry = await frontier.dequeue()
            assert entry is not None
            dispatched.append(entry.url.value.rsplit("/", 1)[-1])

        assert "starved" in dispatched, "LOW entry starved under continuous HIGH traffic"

    async def test_starvation_wait_is_bounded_by_two_intervals(self) -> None:
        # With an empty queue behind it, a LOW entry needs two promotions to
        # reach HIGH, then wins on arrival order against later arrivals.
        interval = 5
        frontier = a_frontier(aging_interval=interval, max_size=10_000)
        await frontier.enqueue(an_entry("starved", CrawlPriority.LOW))

        for index in range(100):
            await frontier.enqueue(an_entry(f"h{index}", CrawlPriority.HIGH))
        position = (await drain(frontier, 100)).index("starved")
        assert position <= 2 * interval

    async def test_aged_entry_outranks_newer_high_priority_arrivals(self) -> None:
        frontier = a_frontier(aging_interval=2, max_size=100)
        await frontier.enqueue(an_entry("aged", CrawlPriority.LOW))
        # Burn cycles so the LOW entry reaches HIGH.
        for index in range(4):
            await frontier.enqueue(an_entry(f"filler{index}", CrawlPriority.HIGH))
        await drain(frontier, 4)
        await frontier.enqueue(an_entry("newcomer", CrawlPriority.HIGH))
        assert await drain(frontier, 2) == ["aged", "newcomer"]

    async def test_ageing_is_deterministic_across_runs(self) -> None:
        async def run() -> list[str]:
            frontier = a_frontier(aging_interval=3, max_size=1_000)
            for index in range(20):
                await frontier.enqueue(an_entry(f"l{index}", CrawlPriority.LOW))
                await frontier.enqueue(an_entry(f"h{index}", CrawlPriority.HIGH))
            return await drain(frontier, 40)

        assert await run() == await run()

    async def test_no_ageing_when_interval_exceeds_the_workload(self) -> None:
        # Strict priority ordering is preserved when nothing ages.
        frontier = a_frontier(aging_interval=1_000_000)
        await frontier.enqueue(an_entry("low", CrawlPriority.LOW))
        for index in range(5):
            await frontier.enqueue(an_entry(f"h{index}", CrawlPriority.HIGH))
        assert (await drain(frontier, 6))[-1] == "low"

    async def test_every_entry_is_eventually_dispatched(self) -> None:
        frontier = a_frontier(aging_interval=4, max_size=1_000)
        expected: set[str] = set()
        for index in range(50):
            for priority in CrawlPriority:
                name = f"{priority.name}{index}"
                expected.add(name)
                await frontier.enqueue(an_entry(name, priority))
        assert set(await drain(frontier, len(expected))) == expected
        assert await frontier.empty()


class TestBackpressure:
    async def test_enqueue_beyond_capacity_raises(self) -> None:
        frontier = a_frontier(max_size=3)
        for index in range(3):
            await frontier.enqueue(an_entry(str(index)))
        with pytest.raises(FrontierFullError, match="full"):
            await frontier.enqueue(an_entry("overflow"))

    async def test_rejected_entry_is_not_queued(self) -> None:
        frontier = a_frontier(max_size=1)
        await frontier.enqueue(an_entry("kept"))
        with pytest.raises(FrontierFullError):
            await frontier.enqueue(an_entry("rejected"))
        assert await frontier.size() == 1
        assert await drain(frontier, 1) == ["kept"]

    async def test_nothing_is_evicted_to_make_room(self) -> None:
        # URLs are never silently dropped; the caller decides what to do.
        frontier = a_frontier(max_size=2)
        await frontier.enqueue(an_entry("a", CrawlPriority.LOW))
        await frontier.enqueue(an_entry("b", CrawlPriority.LOW))
        with pytest.raises(FrontierFullError):
            await frontier.enqueue(an_entry("urgent", CrawlPriority.HIGH))
        assert await drain(frontier, 2) == ["a", "b"]

    async def test_capacity_frees_after_dequeue(self) -> None:
        frontier = a_frontier(max_size=1)
        await frontier.enqueue(an_entry("a"))
        await frontier.dequeue()
        await frontier.enqueue(an_entry("b"))
        assert await frontier.size() == 1

    async def test_error_names_the_rejected_url(self) -> None:
        frontier = a_frontier(max_size=1)
        await frontier.enqueue(an_entry("a"))
        with pytest.raises(FrontierFullError, match="overflow"):
            await frontier.enqueue(an_entry("overflow"))

    def test_full_error_is_in_the_exception_hierarchy(self) -> None:
        assert issubclass(FrontierFullError, FrontierError)
        assert issubclass(FrontierFullError, CrawlerError)


class TestSnapshot:
    async def test_empty_snapshot(self) -> None:
        snapshot = await a_frontier(max_size=10).snapshot()
        assert snapshot.depth == 0
        assert snapshot.is_empty
        assert snapshot.oldest_entry_age_seconds is None
        assert snapshot.newest_entry_age_seconds is None
        assert all(snapshot.count_for(priority) == 0 for priority in CrawlPriority)

    async def test_counts_are_reported_per_priority(self) -> None:
        frontier = a_frontier()
        for index in range(3):
            await frontier.enqueue(an_entry(f"h{index}", CrawlPriority.HIGH))
        for index in range(2):
            await frontier.enqueue(an_entry(f"l{index}", CrawlPriority.LOW))
        snapshot = await frontier.snapshot()
        assert snapshot.depth == 5
        assert snapshot.count_for(CrawlPriority.HIGH) == 3
        assert snapshot.count_for(CrawlPriority.NORMAL) == 0
        assert snapshot.count_for(CrawlPriority.LOW) == 2

    async def test_ages_track_the_clock(self) -> None:
        clock = FakeClock()
        frontier = a_frontier(clock=clock)
        await frontier.enqueue(an_entry("oldest"))
        clock.advance(30)
        await frontier.enqueue(an_entry("newest"))
        clock.advance(10)
        snapshot = await frontier.snapshot()
        assert snapshot.oldest_entry_age_seconds == 40.0
        assert snapshot.newest_entry_age_seconds == 10.0

    async def test_ages_span_priorities(self) -> None:
        # The oldest entry may sit in any bucket.
        clock = FakeClock()
        frontier = a_frontier(clock=clock)
        await frontier.enqueue(an_entry("low", CrawlPriority.LOW))
        clock.advance(50)
        await frontier.enqueue(an_entry("high", CrawlPriority.HIGH))
        clock.advance(5)
        snapshot = await frontier.snapshot()
        assert snapshot.oldest_entry_age_seconds == 55.0
        assert snapshot.newest_entry_age_seconds == 5.0

    async def test_capacity_and_utilisation_are_reported(self) -> None:
        frontier = a_frontier(max_size=4)
        for index in range(2):
            await frontier.enqueue(an_entry(str(index)))
        snapshot = await frontier.snapshot()
        assert snapshot.capacity == 4
        assert snapshot.utilisation == 0.5

    async def test_snapshot_is_immutable(self) -> None:
        import dataclasses

        frontier = a_frontier()
        await frontier.enqueue(an_entry("a"))
        snapshot = await frontier.snapshot()
        with pytest.raises(dataclasses.FrozenInstanceError):
            snapshot.depth = 99  # type: ignore[misc]
        with pytest.raises(TypeError):
            snapshot.counts_by_priority[CrawlPriority.HIGH] = 5  # type: ignore[index]

    async def test_snapshot_is_detached_from_later_mutation(self) -> None:
        frontier = a_frontier()
        await frontier.enqueue(an_entry("a"))
        snapshot = await frontier.snapshot()
        await frontier.enqueue(an_entry("b"))
        assert snapshot.depth == 1


class TestDispatchWindow:
    """`peek_candidates` and `take`, which gating needs to skip a blocked head."""

    async def test_empty_frontier_yields_no_candidates(self) -> None:
        assert await a_frontier().peek_candidates(8) == ()

    async def test_candidates_come_back_in_dispatch_order(self) -> None:
        frontier = a_frontier()
        await frontier.enqueue(an_entry("low", CrawlPriority.LOW))
        await frontier.enqueue(an_entry("high", CrawlPriority.HIGH))
        await frontier.enqueue(an_entry("normal", CrawlPriority.NORMAL))
        window = await frontier.peek_candidates(3)
        assert [c.entry.url.value.rsplit("/", 1)[-1] for c in window] == [
            "high",
            "normal",
            "low",
        ]

    async def test_window_matches_repeated_dequeue_order(self) -> None:
        # The window must predict exactly what draining would produce.
        entries = [(f"n{index}", CrawlPriority(index % 3)) for index in range(12)]
        window_frontier = a_frontier()
        drain_frontier = a_frontier()
        for name, priority in entries:
            await window_frontier.enqueue(an_entry(name, priority))
            await drain_frontier.enqueue(an_entry(name, priority))
        window = await window_frontier.peek_candidates(12)
        assert [c.entry.url.value for c in window] == [
            f"https://example.com/{name}" for name in await drain(drain_frontier, 12)
        ]

    async def test_window_is_bounded_by_limit(self) -> None:
        frontier = a_frontier()
        for index in range(20):
            await frontier.enqueue(an_entry(f"n{index}"))
        assert len(await frontier.peek_candidates(5)) == 5

    async def test_window_is_shorter_than_limit_when_queue_is(self) -> None:
        frontier = a_frontier()
        await frontier.enqueue(an_entry("only"))
        assert len(await frontier.peek_candidates(10)) == 1

    async def test_peeking_consumes_nothing(self) -> None:
        frontier = a_frontier()
        for index in range(5):
            await frontier.enqueue(an_entry(f"n{index}"))
        await frontier.peek_candidates(5)
        await frontier.peek_candidates(5)
        assert await frontier.size() == 5

    async def test_peeking_advances_no_scheduling_state(self) -> None:
        frontier = a_frontier(aging_interval=2)
        await frontier.enqueue(an_entry("low", CrawlPriority.LOW))
        await frontier.enqueue(an_entry("high", CrawlPriority.HIGH))
        for _ in range(20):
            window = await frontier.peek_candidates(2)
            assert window[0].entry.priority is CrawlPriority.HIGH

    async def test_rejects_a_non_positive_limit(self) -> None:
        with pytest.raises(ValueError, match="limit"):
            await a_frontier().peek_candidates(0)

    async def test_take_removes_the_named_entry(self) -> None:
        frontier = a_frontier()
        for index in range(3):
            await frontier.enqueue(an_entry(f"n{index}"))
        window = await frontier.peek_candidates(3)
        taken = await frontier.take(window[1])
        assert taken is not None
        assert taken.url.value.endswith("/n1")
        assert await frontier.size() == 2

    async def test_take_can_skip_the_head(self) -> None:
        # Exactly what happens when the head's domain is rate-limited.
        frontier = a_frontier()
        await frontier.enqueue(an_entry("blocked"))
        await frontier.enqueue(an_entry("eligible"))
        window = await frontier.peek_candidates(2)
        await frontier.take(window[1])
        assert await drain(frontier, 1) == ["blocked"]

    async def test_take_leaves_remaining_order_intact(self) -> None:
        frontier = a_frontier()
        for index in range(5):
            await frontier.enqueue(an_entry(f"n{index}"))
        window = await frontier.peek_candidates(5)
        await frontier.take(window[2])
        assert await drain(frontier, 4) == ["n0", "n1", "n3", "n4"]

    async def test_take_of_an_absent_candidate_returns_none(self) -> None:
        frontier = a_frontier()
        await frontier.enqueue(an_entry("only"))
        window = await frontier.peek_candidates(1)
        assert await frontier.take(window[0]) is not None
        assert await frontier.take(window[0]) is None

    async def test_take_counts_as_a_dispatch_for_ageing(self) -> None:
        # Skipping the head must still age everything left behind.
        frontier = a_frontier(aging_interval=2)
        await frontier.enqueue(an_entry("aged", CrawlPriority.LOW))
        for index in range(4):
            await frontier.enqueue(an_entry(f"h{index}", CrawlPriority.HIGH))
        for _ in range(4):
            window = await frontier.peek_candidates(4)
            eligible = next(c for c in window if c.entry.priority is CrawlPriority.HIGH)
            await frontier.take(eligible)
        assert await drain(frontier, 1) == ["aged"]


class TestStress:
    async def test_one_hundred_thousand_enqueue_dequeue(self) -> None:
        total = 100_000
        frontier = a_frontier(max_size=total, aging_interval=64)
        priorities = list(CrawlPriority)
        for index in range(total):
            await frontier.enqueue(an_entry(f"u{index}", priorities[index % len(priorities)]))
        assert await frontier.size() == total

        seen = 0
        while await frontier.dequeue() is not None:
            seen += 1
        assert seen == total
        assert await frontier.empty()

    async def test_no_entry_is_lost_or_duplicated_under_churn(self) -> None:
        frontier = a_frontier(max_size=5_000, aging_interval=16)
        priorities = list(CrawlPriority)
        dispatched: list[str] = []
        enqueued: set[str] = set()

        for index in range(5_000):
            name = f"u{index}"
            enqueued.add(name)
            await frontier.enqueue(an_entry(name, priorities[index % len(priorities)]))
            if index % 3 == 0:
                entry = await frontier.dequeue()
                assert entry is not None
                dispatched.append(entry.url.value.rsplit("/", 1)[-1])

        while (entry := await frontier.dequeue()) is not None:
            dispatched.append(entry.url.value.rsplit("/", 1)[-1])

        assert len(dispatched) == len(enqueued)
        assert set(dispatched) == enqueued
