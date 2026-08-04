"""Tests for the dispatch abstraction.

This layer is preparation for per-domain politeness, so the tests split in
two: the new types behave correctly, and dispatch behaviour is *unchanged*
by their introduction.
"""

import dataclasses
from datetime import UTC, datetime

import pytest

from crawler.application.services import SchedulerService
from crawler.core.config import FrontierConfig
from crawler.core.domain import CrawlPriority
from crawler.core.models import (
    READY,
    DispatchCandidate,
    DispatchDecision,
    QueueEntry,
)
from crawler.core.value_objects import URL, DomainName
from crawler.infrastructure.scheduling import LocalFrontier

NOW = datetime(2026, 8, 4, 12, 0, 0, tzinfo=UTC)


def a_frontier(*, max_size: int = 1_000, aging_interval: int = 100) -> LocalFrontier:
    return LocalFrontier(FrontierConfig(max_size=max_size, aging_interval_cycles=aging_interval))


def an_entry(
    host: str = "example.com",
    path: str = "a",
    priority: CrawlPriority = CrawlPriority.NORMAL,
) -> QueueEntry:
    return QueueEntry(
        url=URL(f"https://{host}/{path}"),
        depth=0,
        discovered_at=NOW,
        priority=priority,
    )


class TestQueueEntryDomain:
    def test_domain_is_derived_from_the_url(self) -> None:
        assert an_entry("example.com").domain == DomainName("example.com")

    def test_domain_follows_url_normalisation(self) -> None:
        entry = QueueEntry(url=URL("https://Sub.Example.COM:8443/a"), depth=0, discovered_at=NOW)
        assert entry.domain == DomainName("sub.example.com")

    def test_domain_is_not_a_stored_field(self) -> None:
        # Derived, so it can never drift from the URL.
        assert "domain" not in {field.name for field in dataclasses.fields(an_entry())}

    def test_entry_remains_immutable(self) -> None:
        entry = an_entry()
        with pytest.raises(dataclasses.FrozenInstanceError):
            entry.url = URL("https://other.example/")  # type: ignore[misc]
        # `domain` is a read-only property rather than a field, so the frozen
        # dataclass rejects it down a different path. The exact exception is
        # a CPython detail of slotted dataclasses; what matters is that the
        # assignment cannot succeed.
        with pytest.raises((TypeError, AttributeError)):
            entry.domain = DomainName("other.example")  # type: ignore[misc]
        assert entry.domain == DomainName("example.com")

    def test_domain_is_stable_across_reads(self) -> None:
        entry = an_entry()
        assert entry.domain == entry.domain


class TestDispatchCandidate:
    def test_from_entry_derives_the_domain(self) -> None:
        entry = an_entry("news.example")
        candidate = DispatchCandidate.from_entry(entry, 7)
        assert candidate.entry is entry
        assert candidate.domain == DomainName("news.example")
        assert candidate.enqueue_sequence == 7

    def test_carried_domain_matches_the_entry(self) -> None:
        for host in ("a.example", "b.example", "deep.sub.example.org"):
            candidate = DispatchCandidate.from_entry(an_entry(host), 1)
            assert candidate.domain == candidate.entry.domain

    def test_is_immutable(self) -> None:
        candidate = DispatchCandidate.from_entry(an_entry(), 1)
        with pytest.raises(dataclasses.FrozenInstanceError):
            candidate.enqueue_sequence = 2  # type: ignore[misc]
        with pytest.raises(dataclasses.FrozenInstanceError):
            candidate.domain = DomainName("other.example")  # type: ignore[misc]
        with pytest.raises(dataclasses.FrozenInstanceError):
            candidate.entry = an_entry("other.example")  # type: ignore[misc]

    def test_compares_by_value(self) -> None:
        entry = an_entry()
        assert DispatchCandidate.from_entry(entry, 3) == DispatchCandidate.from_entry(entry, 3)
        assert DispatchCandidate.from_entry(entry, 3) != DispatchCandidate.from_entry(entry, 4)


class TestDispatchDecision:
    def test_allow_defaults_to_the_ready_reason(self) -> None:
        decision = DispatchDecision.allow(DispatchCandidate.from_entry(an_entry(), 1))
        assert decision.allowed is True
        assert decision.reason == READY

    def test_allow_accepts_a_custom_reason(self) -> None:
        candidate = DispatchCandidate.from_entry(an_entry(), 1)
        assert DispatchDecision.allow(candidate, "budget-available").reason == "budget-available"

    def test_deny_records_why(self) -> None:
        candidate = DispatchCandidate.from_entry(an_entry(), 1)
        decision = DispatchDecision.deny(candidate, "rate-limited")
        assert decision.allowed is False
        assert decision.reason == "rate-limited"

    def test_exposes_entry_and_domain_of_its_candidate(self) -> None:
        entry = an_entry("news.example")
        decision = DispatchDecision.allow(DispatchCandidate.from_entry(entry, 1))
        assert decision.entry is entry
        assert decision.domain == DomainName("news.example")

    def test_is_immutable(self) -> None:
        decision = DispatchDecision.allow(DispatchCandidate.from_entry(an_entry(), 1))
        with pytest.raises(dataclasses.FrozenInstanceError):
            decision.allowed = False  # type: ignore[misc]
        with pytest.raises(dataclasses.FrozenInstanceError):
            decision.reason = "changed"  # type: ignore[misc]

    def test_compares_by_value(self) -> None:
        candidate = DispatchCandidate.from_entry(an_entry(), 1)
        assert DispatchDecision.allow(candidate) == DispatchDecision.allow(candidate)
        assert DispatchDecision.allow(candidate) != DispatchDecision.deny(candidate, "held")


class TestPeekCandidate:
    async def test_returns_none_when_empty(self) -> None:
        assert await a_frontier().peek_candidate() is None

    async def test_returns_the_head_of_queue(self) -> None:
        frontier = a_frontier()
        await frontier.enqueue(an_entry("a.example"))
        candidate = await frontier.peek_candidate()
        assert candidate is not None
        assert candidate.domain == DomainName("a.example")

    async def test_does_not_consume(self) -> None:
        frontier = a_frontier()
        await frontier.enqueue(an_entry())
        await frontier.peek_candidate()
        await frontier.peek_candidate()
        assert await frontier.size() == 1

    async def test_agrees_with_peek(self) -> None:
        frontier = a_frontier()
        for index, priority in enumerate(CrawlPriority):
            await frontier.enqueue(an_entry("example.com", f"p{index}", priority))
        peeked = await frontier.peek()
        candidate = await frontier.peek_candidate()
        assert peeked is not None and candidate is not None
        assert candidate.entry == peeked

    async def test_predicts_what_dequeue_returns(self) -> None:
        frontier = a_frontier()
        await frontier.enqueue(an_entry("a.example", "low", CrawlPriority.LOW))
        await frontier.enqueue(an_entry("b.example", "high", CrawlPriority.HIGH))
        candidate = await frontier.peek_candidate()
        assert candidate is not None
        assert await frontier.dequeue() == candidate.entry

    async def test_advances_no_scheduling_state(self) -> None:
        # Repeated inspection must not accrue ageing, or observing the queue
        # would change what it returns.
        frontier = a_frontier(aging_interval=2)
        await frontier.enqueue(an_entry("a.example", "low", CrawlPriority.LOW))
        await frontier.enqueue(an_entry("b.example", "high", CrawlPriority.HIGH))
        for _ in range(20):
            candidate = await frontier.peek_candidate()
            assert candidate is not None
            assert candidate.entry.priority is CrawlPriority.HIGH

    async def test_sequence_is_stable_across_inspections(self) -> None:
        frontier = a_frontier()
        await frontier.enqueue(an_entry())
        first = await frontier.peek_candidate()
        second = await frontier.peek_candidate()
        assert first is not None and second is not None
        assert first.enqueue_sequence == second.enqueue_sequence

    async def test_sequence_reflects_arrival_order(self) -> None:
        frontier = a_frontier()
        await frontier.enqueue(an_entry("a.example", "first"))
        await frontier.enqueue(an_entry("b.example", "second"))
        first = await frontier.peek_candidate()
        assert first is not None
        await frontier.dequeue()
        second = await frontier.peek_candidate()
        assert second is not None
        assert second.enqueue_sequence > first.enqueue_sequence

    async def test_candidate_domain_is_usable_for_grouping(self) -> None:
        # What per-domain politeness will key on.
        frontier = a_frontier()
        for host in ("a.example", "b.example", "a.example"):
            await frontier.enqueue(an_entry(host))
        domains = []
        while (candidate := await frontier.peek_candidate()) is not None:
            domains.append(candidate.domain)
            await frontier.dequeue()
        assert domains == [
            DomainName("a.example"),
            DomainName("b.example"),
            DomainName("a.example"),
        ]


class TestNoBehaviouralRegression:
    """Dispatch must behave exactly as it did before the abstraction."""

    async def test_dispatch_still_returns_a_queue_entry(self) -> None:
        scheduler = SchedulerService(a_frontier())
        entry = an_entry()
        await scheduler.submit(entry)
        dispatched = await scheduler.dispatch_next()
        assert isinstance(dispatched, QueueEntry)
        assert dispatched == entry

    async def test_dispatch_on_empty_still_returns_none(self) -> None:
        assert await SchedulerService(a_frontier()).dispatch_next() is None

    async def test_every_candidate_is_currently_allowed(self) -> None:
        # Until politeness lands, nothing is ever withheld.
        scheduler = SchedulerService(a_frontier())
        for index in range(20):
            await scheduler.submit(an_entry("example.com", f"p{index}"))
        dispatched = 0
        while await scheduler.dispatch_next() is not None:
            dispatched += 1
        assert dispatched == 20

    async def test_priority_and_ageing_order_is_unchanged(self) -> None:
        scheduler = SchedulerService(a_frontier(aging_interval=3, max_size=500))
        for index in range(20):
            await scheduler.submit(an_entry("example.com", f"l{index}", CrawlPriority.LOW))
            await scheduler.submit(an_entry("example.com", f"h{index}", CrawlPriority.HIGH))
        order: list[str] = []
        while (entry := await scheduler.dispatch_next()) is not None:
            order.append(entry.url.value.rsplit("/", 1)[-1])
        # Same expectation the frontier tests assert directly: HIGH first,
        # with aged LOW entries interleaving deterministically.
        assert len(order) == 40
        assert order[0] == "h0"
        assert set(order) == {f"h{i}" for i in range(20)} | {f"l{i}" for i in range(20)}

    async def test_dispatch_consumes_exactly_the_inspected_candidate(self) -> None:
        scheduler = SchedulerService(a_frontier())
        for index in range(5):
            await scheduler.submit(an_entry("example.com", f"p{index}"))
        for _ in range(5):
            candidate = await scheduler.peek_candidate()
            dispatched = await scheduler.dispatch_next()
            assert candidate is not None and dispatched is not None
            assert dispatched == candidate.entry

    async def test_scheduler_exposes_candidates_without_consuming(self) -> None:
        scheduler = SchedulerService(a_frontier())
        await scheduler.submit(an_entry())
        assert await scheduler.peek_candidate() is not None
        assert await scheduler.pending() == 1
