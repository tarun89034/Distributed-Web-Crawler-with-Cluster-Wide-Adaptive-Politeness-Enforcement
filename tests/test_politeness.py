"""Tests for the politeness controller and its integration with dispatch.

Every test injects a clock, so nothing sleeps and no assertion depends on
wall-clock timing.
"""

import dataclasses
import logging
from datetime import UTC, datetime, timedelta

import pytest

from crawler.application.services import SchedulerService
from crawler.core.config import FrontierConfig, RateLimiterConfig
from crawler.core.domain import CrawlPriority
from crawler.core.exceptions import RateLimiterError
from crawler.core.interfaces import DispatchGate
from crawler.core.models import DispatchCandidate, PolitenessSnapshot, QueueEntry
from crawler.core.value_objects import URL, DomainName
from crawler.infrastructure.scheduling import (
    REASON_RATE_LIMITED,
    REASON_RETRY_AFTER,
    AllowAllDispatchGate,
    LocalFrontier,
    PolitenessController,
)

START = datetime(2026, 8, 4, 12, 0, 0, tzinfo=UTC)


class FakeClock:
    """A clock that moves only when a test says so."""

    def __init__(self, start: datetime = START) -> None:
        self.now = start

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


def a_config(*, rate: float = 1.0, burst: int = 1, lookahead: int = 8) -> RateLimiterConfig:
    return RateLimiterConfig(
        default_requests_per_second=rate,
        burst_capacity=burst,
        dispatch_lookahead=lookahead,
    )


def a_controller(
    *, rate: float = 1.0, burst: int = 1, clock: FakeClock | None = None
) -> tuple[PolitenessController, FakeClock]:
    the_clock = clock if clock is not None else FakeClock()
    return PolitenessController(a_config(rate=rate, burst=burst), clock=the_clock), the_clock


def an_entry(
    host: str, path: str = "a", priority: CrawlPriority = CrawlPriority.NORMAL
) -> QueueEntry:
    return QueueEntry(
        url=URL(f"https://{host}/{path}"),
        depth=0,
        discovered_at=START,
        priority=priority,
    )


def a_candidate(host: str, sequence: int = 1) -> DispatchCandidate:
    return DispatchCandidate.from_entry(an_entry(host), sequence)


def a_frontier(*, max_size: int = 10_000, clock: FakeClock | None = None) -> LocalFrontier:
    return LocalFrontier(
        FrontierConfig(max_size=max_size, aging_interval_cycles=1_000_000),
        clock=clock,
    )


class TestPortConformance:
    def test_controller_satisfies_the_dispatch_gate_port(self) -> None:
        controller, _ = a_controller()
        gate: DispatchGate = controller
        assert gate.evaluate(a_candidate("example.com")).allowed is True

    def test_allow_all_gate_satisfies_the_port(self) -> None:
        gate: DispatchGate = AllowAllDispatchGate()
        assert gate.next_wakeup() is None
        assert gate.evaluate(a_candidate("example.com")).allowed is True


class TestCanDispatch:
    def test_an_unseen_domain_may_be_contacted_immediately(self) -> None:
        controller, _ = a_controller()
        assert controller.can_dispatch(DomainName("example.com")) is True

    def test_spending_the_only_token_blocks_the_domain(self) -> None:
        controller, _ = a_controller(burst=1)
        domain = DomainName("example.com")
        controller.reserve_token(domain)
        assert controller.can_dispatch(domain) is False

    def test_the_domain_recovers_as_tokens_refill(self) -> None:
        controller, clock = a_controller(rate=1.0, burst=1)
        domain = DomainName("example.com")
        controller.reserve_token(domain)
        clock.advance(1.0)
        assert controller.can_dispatch(domain) is True

    def test_asking_does_not_spend_anything(self) -> None:
        controller, _ = a_controller(burst=1)
        domain = DomainName("example.com")
        for _ in range(10):
            assert controller.can_dispatch(domain) is True
        assert controller.current_state(domain).available_tokens == 1.0

    def test_burst_allows_several_before_blocking(self) -> None:
        controller, _ = a_controller(burst=3)
        domain = DomainName("example.com")
        for _ in range(3):
            controller.reserve_token(domain)
        assert controller.can_dispatch(domain) is False


class TestDomainIsolation:
    def test_exhausting_one_domain_leaves_others_untouched(self) -> None:
        controller, _ = a_controller(burst=1)
        controller.reserve_token(DomainName("a.example"))
        assert controller.can_dispatch(DomainName("a.example")) is False
        assert controller.can_dispatch(DomainName("b.example")) is True

    def test_state_is_tracked_per_domain(self) -> None:
        controller, _ = a_controller(burst=5)
        controller.reserve_token(DomainName("a.example"))
        controller.reserve_token(DomainName("a.example"))
        controller.reserve_token(DomainName("b.example"))
        assert controller.current_state(DomainName("a.example")).available_tokens == 3.0
        assert controller.current_state(DomainName("b.example")).available_tokens == 4.0

    def test_domains_are_created_lazily(self) -> None:
        controller, _ = a_controller()
        assert controller.tracked_domains == 0
        controller.can_dispatch(DomainName("a.example"))
        assert controller.tracked_domains == 1


class TestReserve:
    def test_reserve_reports_the_remaining_balance(self) -> None:
        controller, _ = a_controller(burst=3)
        assert controller.reserve_token(DomainName("example.com")) == 2.0

    def test_reserving_without_a_token_is_a_loud_bug(self) -> None:
        # Reaching here means dispatch happened without an allowing
        # decision, which is a scheduling defect, not a rate condition.
        controller, _ = a_controller(burst=1)
        domain = DomainName("example.com")
        controller.reserve_token(domain)
        with pytest.raises(RateLimiterError, match="no token available"):
            controller.reserve_token(domain)

    def test_reserve_records_the_dispatch(self) -> None:
        controller, clock = a_controller(burst=5)
        domain = DomainName("example.com")
        controller.reserve_token(domain)
        state = controller.current_state(domain)
        assert state.last_dispatch_at == clock.now
        assert state.queued_dispatches == 1


class TestRetryAfter:
    def test_an_active_deadline_blocks_a_full_bucket(self) -> None:
        # A site asking to be left alone outranks having tokens to spend.
        controller, clock = a_controller(burst=10)
        domain = DomainName("example.com")
        assert controller.can_dispatch(domain) is True
        controller.register_retry_after(domain, clock.now + timedelta(seconds=60))
        assert controller.can_dispatch(domain) is False
        assert controller.current_state(domain).available_tokens == 10.0

    def test_the_deadline_expires_on_its_own(self) -> None:
        controller, clock = a_controller(burst=10)
        domain = DomainName("example.com")
        controller.register_retry_after(domain, clock.now + timedelta(seconds=30))
        clock.advance(29.0)
        assert controller.can_dispatch(domain) is False
        clock.advance(2.0)
        assert controller.can_dispatch(domain) is True

    def test_the_reason_names_retry_after(self) -> None:
        controller, clock = a_controller(burst=10)
        controller.register_retry_after(DomainName("example.com"), clock.now + timedelta(seconds=5))
        decision = controller.evaluate(a_candidate("example.com"))
        assert decision.allowed is False
        assert decision.reason == REASON_RETRY_AFTER

    def test_rate_limiting_is_reported_separately(self) -> None:
        controller, _ = a_controller(burst=1)
        controller.reserve_token(DomainName("example.com"))
        decision = controller.evaluate(a_candidate("example.com"))
        assert decision.reason == REASON_RATE_LIMITED

    def test_a_past_deadline_is_not_recorded(self) -> None:
        controller, clock = a_controller()
        domain = DomainName("example.com")
        controller.register_retry_after(domain, clock.now - timedelta(seconds=10))
        assert controller.can_dispatch(domain) is True
        assert controller.current_state(domain).retry_after_until is None

    def test_the_delta_form_is_supported(self) -> None:
        controller, clock = a_controller(burst=10)
        domain = DomainName("example.com")
        controller.register_retry_after_seconds(domain, 30.0)
        assert controller.can_dispatch(domain) is False
        clock.advance(31.0)
        assert controller.can_dispatch(domain) is True

    def test_a_negative_delta_is_rejected(self) -> None:
        controller, _ = a_controller()
        with pytest.raises(RateLimiterError):
            controller.register_retry_after_seconds(DomainName("example.com"), -1.0)

    def test_a_naive_deadline_is_rejected(self) -> None:
        controller, _ = a_controller()
        with pytest.raises(RateLimiterError, match="timezone-aware"):
            controller.register_retry_after(
                DomainName("example.com"), datetime(2026, 8, 4, 13, 0, 0)
            )

    def test_a_deadline_can_be_cleared(self) -> None:
        controller, clock = a_controller(burst=10)
        domain = DomainName("example.com")
        controller.register_retry_after(domain, clock.now + timedelta(seconds=60))
        controller.clear_retry_after(domain)
        assert controller.can_dispatch(domain) is True

    def test_a_deadline_affects_only_its_domain(self) -> None:
        controller, clock = a_controller(burst=10)
        controller.register_retry_after(DomainName("a.example"), clock.now + timedelta(seconds=60))
        assert controller.can_dispatch(DomainName("b.example")) is True


class TestNextWakeup:
    def test_none_when_nothing_is_blocked(self) -> None:
        controller, _ = a_controller()
        controller.can_dispatch(DomainName("example.com"))
        assert controller.next_wakeup() is None

    def test_reports_when_tokens_return(self) -> None:
        controller, clock = a_controller(rate=2.0, burst=1)
        controller.reserve_token(DomainName("example.com"))
        assert controller.next_wakeup() == clock.now + timedelta(seconds=0.5)

    def test_reports_the_retry_after_deadline(self) -> None:
        controller, clock = a_controller(burst=10)
        deadline = clock.now + timedelta(seconds=45)
        controller.register_retry_after(DomainName("example.com"), deadline)
        assert controller.next_wakeup() == deadline

    def test_reports_the_earliest_across_domains(self) -> None:
        controller, clock = a_controller(rate=1.0, burst=1)
        controller.reserve_token(DomainName("soon.example"))
        controller.register_retry_after(
            DomainName("later.example"), clock.now + timedelta(seconds=600)
        )
        assert controller.next_wakeup() == clock.now + timedelta(seconds=1.0)

    def test_can_be_restricted_to_domains_with_work(self) -> None:
        # A blocked domain with an empty queue is no reason to wake.
        controller, clock = a_controller(rate=1.0, burst=1)
        controller.reserve_token(DomainName("idle.example"))
        controller.reserve_token(DomainName("busy.example"))
        clock.advance(0.5)
        restricted = controller.next_wakeup([DomainName("busy.example")])
        assert restricted == clock.now + timedelta(seconds=0.5)

    def test_waiting_until_the_wakeup_makes_dispatch_possible(self) -> None:
        # The property that makes sleeping unnecessary: wake once, exactly.
        controller, clock = a_controller(rate=4.0, burst=1)
        domain = DomainName("example.com")
        controller.reserve_token(domain)
        wakeup = controller.next_wakeup()
        assert wakeup is not None
        clock.now = wakeup
        assert controller.can_dispatch(domain) is True


class TestSnapshot:
    def test_empty_snapshot(self) -> None:
        controller, clock = a_controller()
        snapshot = controller.snapshot()
        assert isinstance(snapshot, PolitenessSnapshot)
        assert snapshot.domain_count == 0
        assert snapshot.blocked_domains == ()
        assert snapshot.taken_at == clock.now

    def test_reports_tokens_rates_and_blocking(self) -> None:
        controller, clock = a_controller(rate=2.0, burst=4)
        controller.reserve_token(DomainName("a.example"))
        controller.register_retry_after(DomainName("b.example"), clock.now + timedelta(seconds=10))
        snapshot = controller.snapshot()

        assert snapshot.domain_count == 2
        assert snapshot.token_counts[DomainName("a.example")] == 3.0
        assert snapshot.rates[DomainName("a.example")] == 2.0
        assert snapshot.blocked_domains == (DomainName("b.example"),)
        assert snapshot.retry_after_domains == (DomainName("b.example"),)
        assert DomainName("b.example") in snapshot.retry_after_deadlines

    def test_domains_are_ordered_by_name(self) -> None:
        controller, _ = a_controller()
        for host in ("c.example", "a.example", "b.example"):
            controller.can_dispatch(DomainName(host))
        assert [view.domain.value for view in controller.snapshot().domains] == [
            "a.example",
            "b.example",
            "c.example",
        ]

    def test_snapshot_includes_the_next_wakeup(self) -> None:
        controller, clock = a_controller(rate=1.0, burst=1)
        controller.reserve_token(DomainName("example.com"))
        assert controller.snapshot().next_wakeup == clock.now + timedelta(seconds=1.0)

    def test_snapshot_is_immutable(self) -> None:
        controller, _ = a_controller()
        controller.can_dispatch(DomainName("example.com"))
        snapshot = controller.snapshot()
        with pytest.raises(dataclasses.FrozenInstanceError):
            snapshot.taken_at = START  # type: ignore[misc]
        with pytest.raises(TypeError):
            snapshot.token_counts[DomainName("x.example")] = 1.0  # type: ignore[index]

    def test_snapshot_is_detached_from_later_change(self) -> None:
        controller, _ = a_controller(burst=5)
        domain = DomainName("example.com")
        controller.can_dispatch(domain)
        snapshot = controller.snapshot()
        controller.reserve_token(domain)
        assert snapshot.token_counts[domain] == 5.0

    def test_view_for_finds_a_domain(self) -> None:
        controller, _ = a_controller()
        controller.can_dispatch(DomainName("example.com"))
        snapshot = controller.snapshot()
        assert snapshot.view_for(DomainName("example.com")) is not None
        assert snapshot.view_for(DomainName("absent.example")) is None


class TestRoundRobinFairness:
    def test_a_backlogged_domain_does_not_monopolise(self) -> None:
        # Ten queued URLs for one domain, one for another, both eligible:
        # the quiet domain must not wait behind the whole backlog.
        controller, _ = a_controller(rate=100.0, burst=100)
        candidates = [a_candidate("busy.example", i) for i in range(1, 11)]
        candidates.append(a_candidate("quiet.example", 11))

        first = controller.select(candidates)
        controller.reserve(first.candidate)
        second = controller.select([c for c in candidates if c is not first.candidate])
        assert first.candidate.domain == DomainName("busy.example")
        assert second.candidate.domain == DomainName("quiet.example")

    def test_rotation_is_deterministic(self) -> None:
        def run() -> list[str]:
            controller, _ = a_controller(rate=100.0, burst=100)
            pool = [a_candidate(f"d{i}.example", i) for i in range(1, 5)]
            order = []
            for _ in range(12):
                decision = controller.select(pool)
                controller.reserve(decision.candidate)
                order.append(decision.candidate.domain.value)
            return order

        assert run() == run()

    def test_every_eligible_domain_is_served_in_turn(self) -> None:
        controller, _ = a_controller(rate=100.0, burst=100)
        pool = [a_candidate(f"d{i}.example", i) for i in range(1, 5)]
        served = []
        for _ in range(8):
            decision = controller.select(pool)
            controller.reserve(decision.candidate)
            served.append(decision.candidate.domain.value)
        # Two full rotations of four domains, each appearing exactly twice.
        assert sorted(served[:4]) == [f"d{i}.example" for i in range(1, 5)]
        assert sorted(served[4:]) == [f"d{i}.example" for i in range(1, 5)]

    def test_blocked_domains_are_skipped_not_chosen(self) -> None:
        controller, _ = a_controller(burst=1)
        controller.reserve_token(DomainName("blocked.example"))
        decision = controller.select(
            [a_candidate("blocked.example", 1), a_candidate("open.example", 2)]
        )
        assert decision.allowed is True
        assert decision.candidate.domain == DomainName("open.example")

    def test_all_blocked_denies_and_reports_the_head(self) -> None:
        controller, _ = a_controller(burst=1)
        for host in ("a.example", "b.example"):
            controller.reserve_token(DomainName(host))
        decision = controller.select([a_candidate("a.example", 1), a_candidate("b.example", 2)])
        assert decision.allowed is False
        assert decision.candidate.domain == DomainName("a.example")
        assert decision.reason == REASON_RATE_LIMITED

    def test_select_requires_candidates(self) -> None:
        controller, _ = a_controller()
        with pytest.raises(ValueError, match="at least one"):
            controller.select([])

    def test_selection_is_not_random(self) -> None:
        # Same inputs, same answer — no weighted or random scheduling.
        controller, _ = a_controller(rate=100.0, burst=100)
        pool = [a_candidate(f"d{i}.example", i) for i in range(1, 6)]
        assert len({controller.select(pool).candidate.domain.value for _ in range(50)}) == 1


class TestDispatchGating:
    """The scheduler integration: blocked work stays queued."""

    def build(
        self, *, rate: float = 1.0, burst: int = 1, lookahead: int = 8
    ) -> tuple[SchedulerService, PolitenessController, FakeClock]:
        clock = FakeClock()
        controller = PolitenessController(
            a_config(rate=rate, burst=burst, lookahead=lookahead), clock=clock
        )
        scheduler = SchedulerService(a_frontier(clock=clock), controller, lookahead=lookahead)
        return scheduler, controller, clock

    async def test_a_blocked_url_stays_queued(self) -> None:
        scheduler, _, _ = self.build(burst=1)
        await scheduler.submit(an_entry("example.com", "one"))
        await scheduler.submit(an_entry("example.com", "two"))

        assert await scheduler.dispatch_next() is not None
        assert await scheduler.dispatch_next() is None  # rate-limited
        assert await scheduler.pending() == 1  # not discarded

    async def test_the_url_dispatches_once_tokens_return(self) -> None:
        scheduler, _, clock = self.build(rate=1.0, burst=1)
        await scheduler.submit(an_entry("example.com", "one"))
        await scheduler.submit(an_entry("example.com", "two"))
        await scheduler.dispatch_next()
        assert await scheduler.dispatch_next() is None
        clock.advance(1.0)
        dispatched = await scheduler.dispatch_next()
        assert dispatched is not None
        assert dispatched.url.value.endswith("/two")

    async def test_a_blocked_domain_does_not_stall_other_domains(self) -> None:
        # The reason dispatch inspects a window rather than only the head.
        scheduler, _, _ = self.build(burst=1)
        await scheduler.submit(an_entry("busy.example", "one"))
        await scheduler.submit(an_entry("busy.example", "two"))
        await scheduler.submit(an_entry("other.example", "one"))

        first = await scheduler.dispatch_next()
        second = await scheduler.dispatch_next()
        assert first is not None and second is not None
        assert {first.url.domain.value, second.url.domain.value} == {
            "busy.example",
            "other.example",
        }
        assert await scheduler.pending() == 1

    async def test_retry_after_blocks_dispatch_entirely(self) -> None:
        scheduler, controller, clock = self.build(burst=10)
        await scheduler.submit(an_entry("example.com"))
        controller.register_retry_after(
            DomainName("example.com"), clock.now + timedelta(seconds=60)
        )
        assert await scheduler.dispatch_next() is None
        assert await scheduler.pending() == 1
        clock.advance(61.0)
        assert await scheduler.dispatch_next() is not None

    async def test_tokens_are_charged_only_for_real_dispatches(self) -> None:
        scheduler, controller, _ = self.build(burst=5)
        await scheduler.submit(an_entry("example.com"))
        await scheduler.dispatch_next()
        await scheduler.dispatch_next()  # empty frontier, no charge
        assert controller.current_state(DomainName("example.com")).available_tokens == 4.0

    async def test_scheduler_exposes_the_next_wakeup(self) -> None:
        scheduler, _, clock = self.build(rate=2.0, burst=1)
        await scheduler.submit(an_entry("example.com", "one"))
        await scheduler.submit(an_entry("example.com", "two"))
        await scheduler.dispatch_next()
        assert await scheduler.next_wakeup() == clock.now + timedelta(seconds=0.5)

    async def test_ungated_scheduler_reports_no_wakeup(self) -> None:
        scheduler = SchedulerService(a_frontier())
        assert await scheduler.next_wakeup() is None

    async def test_priority_still_governs_within_a_domain(self) -> None:
        scheduler, _, _ = self.build(rate=100.0, burst=100)
        await scheduler.submit(an_entry("example.com", "low", CrawlPriority.LOW))
        await scheduler.submit(an_entry("example.com", "high", CrawlPriority.HIGH))
        dispatched = await scheduler.dispatch_next()
        assert dispatched is not None
        assert dispatched.url.value.endswith("/high")

    async def test_lookahead_must_be_positive(self) -> None:
        with pytest.raises(ValueError, match="lookahead"):
            SchedulerService(a_frontier(), AllowAllDispatchGate(), lookahead=0)


class TestNoStarvationUnderLoad:
    async def test_every_domain_progresses_under_contention(self) -> None:
        clock = FakeClock()
        controller = PolitenessController(a_config(rate=1.0, burst=1), clock=clock)
        scheduler = SchedulerService(a_frontier(clock=clock), controller, lookahead=16)

        domains = [f"d{index:02d}.example" for index in range(8)]
        for host in domains:
            for path in range(5):
                await scheduler.submit(an_entry(host, f"p{path}"))

        dispatched: dict[str, int] = dict.fromkeys(domains, 0)
        for _ in range(200):
            entry = await scheduler.dispatch_next()
            if entry is None:
                clock.advance(1.0)
                continue
            dispatched[entry.url.domain.value] += 1

        assert all(count == 5 for count in dispatched.values()), dispatched
        assert await scheduler.is_idle()

    async def test_one_hundred_thousand_dispatches(self) -> None:
        clock = FakeClock()
        controller = PolitenessController(a_config(rate=1000.0, burst=1000), clock=clock)
        scheduler = SchedulerService(
            a_frontier(max_size=200_000, clock=clock), controller, lookahead=4
        )

        total = 100_000
        domains = 200
        # Logging is disabled for the duration, and the reason is worth
        # recording because it looked like a slow test for a long time. This
        # test emits roughly 300,000 DEBUG records, and pytest captures every
        # one: the scheduling work takes about five seconds and the capture
        # took two to three *minutes*, which was most of the suite's wall
        # time. Nothing here asserts on a log record, so the capture bought
        # nothing. `logging.disable` is restored in `finally` so a failure
        # cannot leave the rest of the session silent.
        logging.disable(logging.CRITICAL)
        try:
            for index in range(total):
                await scheduler.submit(an_entry(f"d{index % domains:03d}.example", f"p{index}"))

            dispatched = 0
            stalls = 0
            while dispatched < total:
                entry = await scheduler.dispatch_next()
                if entry is None:
                    stalls += 1
                    assert stalls < 10_000, "dispatch stalled without progress"
                    clock.advance(1.0)
                    continue
                dispatched += 1
        finally:
            logging.disable(logging.NOTSET)

        assert dispatched == total
        assert await scheduler.is_idle()
        assert controller.tracked_domains == domains
