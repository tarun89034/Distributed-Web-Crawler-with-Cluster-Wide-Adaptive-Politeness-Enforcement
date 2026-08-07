"""Tests for the durable frontier.

The claim this milestone makes is narrow and testable: **the frontier's
behaviour is unchanged and its contents now survive the process**. So the
suite is organised around proving both halves.

*Unchanged* is checked by running the durable frontier through the same
questions the in-memory one answers — ordering, ageing, capacity, take —
and by an equivalence test that drives both implementations through the same
operations and asserts they dispatch identically.

*Survives* is checked by actually restarting: every recovery test closes the
frontier, opens a new one over the same file, and asks what came back. There
is no test that inspects a table to decide whether persistence "would" work.
Crash tests skip the close entirely, which is what a killed process does.

The journal is a real SQLite file in a `tmp_path`, never a fake. Substituting
storage would leave exactly the thing under test — whether data reaches
disk — unexercised.
"""

import asyncio
import inspect
import sqlite3
import textwrap
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType

import pytest

import crawler.application.services.crawler_service as crawler_service_module
import crawler.application.services.scheduler_service as scheduler_service_module
import crawler.core.interfaces.frontier as frontier_port_module
import crawler.core.models.frontier as frontier_model_module
from crawler.core.config import ConfigLoader, FrontierConfig, MappingConfigSource
from crawler.core.domain import CrawlPriority
from crawler.core.exceptions import ConfigurationError, FrontierFullError, PersistenceError
from crawler.core.models import DispatchCandidate, QueueEntry
from crawler.core.value_objects import URL
from crawler.infrastructure.persistence import (
    FRONTIER_SCHEMA_VERSION,
    SqliteFrontierStore,
)
from crawler.infrastructure.scheduling import DurableFrontier, LocalFrontier
from tests.crawl_support import FakeClock, Harness, InMemoryBloomRepository, a_site

# The same AST guard the earlier milestones use.
from tests.test_membership_invariant import code_tokens

START = datetime(2026, 8, 6, 12, 0, 0, tzinfo=UTC)


def assert_absent_from_code(subject: type[object] | ModuleType, *forbidden: str) -> None:
    """Assert none of ``forbidden`` is referenced by ``subject``'s code."""
    tokens = code_tokens(textwrap.dedent(inspect.getsource(subject)))
    for name in forbidden:
        offenders = sorted(token for token in tokens if name in token)
        assert offenders == [], f"{name!r} is referenced via {offenders}"


def an_entry(
    url: str,
    *,
    depth: int = 0,
    priority: CrawlPriority = CrawlPriority.NORMAL,
    parent: str | None = None,
    at: datetime = START,
) -> QueueEntry:
    """Return a queued work item."""
    return QueueEntry(
        url=URL(url),
        depth=depth,
        discovered_at=at,
        priority=priority,
        parent=URL(parent) if parent is not None else None,
    )


def a_config(*, max_size: int = 1_000, aging: int = 100) -> FrontierConfig:
    """Return frontier settings sized for a test."""
    return FrontierConfig(max_size=max_size, aging_interval_cycles=aging)


def a_frontier(
    path: Path | str,
    *,
    max_size: int = 1_000,
    aging: int = 100,
    retention: int = 256,
    clock: FakeClock | None = None,
) -> DurableFrontier:
    """Return a durable frontier journalling to ``path``.

    Assembled exactly as the composition root assembles it, so a passing test
    is evidence about production wiring rather than about this helper.
    """
    return DurableFrontier(
        LocalFrontier(
            a_config(max_size=max_size, aging=aging),
            clock=clock if clock is not None else FakeClock(START),
        ),
        SqliteFrontierStore(path, in_flight_retention=retention),
    )


async def drain(frontier: DurableFrontier) -> list[str]:
    """Dequeue everything and return the URLs in dispatch order."""
    seen: list[str] = []
    while (entry := await frontier.dequeue()) is not None:
        seen.append(entry.url.value)
    return seen


# ---------------------------------------------------------------------------
# Unit: the queue still behaves like a queue
# ---------------------------------------------------------------------------


class TestEnqueueAndDequeue:
    async def test_an_entry_comes_back_out(self, tmp_path: Path) -> None:
        frontier = a_frontier(tmp_path / "f.db")

        await frontier.enqueue(an_entry("https://example.com/a"))
        entry = await frontier.dequeue()

        assert entry is not None
        assert entry.url == URL("https://example.com/a")
        await frontier.aclose()

    async def test_an_empty_frontier_dequeues_nothing(self, tmp_path: Path) -> None:
        frontier = a_frontier(tmp_path / "f.db")

        assert await frontier.dequeue() is None
        assert await frontier.peek() is None
        assert await frontier.empty() is True
        assert await frontier.size() == 0
        await frontier.aclose()

    async def test_peek_does_not_consume(self, tmp_path: Path) -> None:
        frontier = a_frontier(tmp_path / "f.db")
        await frontier.enqueue(an_entry("https://example.com/a"))

        assert await frontier.peek() is not None
        assert await frontier.size() == 1
        await frontier.aclose()

    async def test_size_tracks_the_queue(self, tmp_path: Path) -> None:
        frontier = a_frontier(tmp_path / "f.db")

        for index in range(5):
            await frontier.enqueue(an_entry(f"https://example.com/{index}"))
        assert await frontier.size() == 5

        await frontier.dequeue()
        assert await frontier.size() == 4
        await frontier.aclose()

    async def test_capacity_is_still_enforced(self, tmp_path: Path) -> None:
        frontier = a_frontier(tmp_path / "f.db", max_size=2)
        await frontier.enqueue(an_entry("https://example.com/a"))
        await frontier.enqueue(an_entry("https://example.com/b"))

        with pytest.raises(FrontierFullError):
            await frontier.enqueue(an_entry("https://example.com/c"))
        await frontier.aclose()

    async def test_a_refused_entry_is_not_left_in_the_journal(self, tmp_path: Path) -> None:
        # The compensating half of journalling before queueing: a URL the
        # queue refused must not come back on the next restart.
        path = tmp_path / "f.db"
        frontier = a_frontier(path, max_size=1)
        await frontier.enqueue(an_entry("https://example.com/a"))
        with pytest.raises(FrontierFullError):
            await frontier.enqueue(an_entry("https://example.com/rejected"))
        await frontier.aclose()

        restarted = a_frontier(path, max_size=10)
        await restarted.recover()

        assert await drain(restarted) == ["https://example.com/a"]
        await restarted.aclose()

    async def test_clear_empties_both_memory_and_journal(self, tmp_path: Path) -> None:
        path = tmp_path / "f.db"
        frontier = a_frontier(path)
        for index in range(3):
            await frontier.enqueue(an_entry(f"https://example.com/{index}"))

        await frontier.clear()
        assert await frontier.size() == 0
        await frontier.aclose()

        restarted = a_frontier(path)
        result = await restarted.recover()

        assert result.total == 0
        await restarted.aclose()


class TestOrdering:
    async def test_equal_priorities_dispatch_in_arrival_order(self, tmp_path: Path) -> None:
        frontier = a_frontier(tmp_path / "f.db")
        for index in range(5):
            await frontier.enqueue(an_entry(f"https://example.com/{index}"))

        assert await drain(frontier) == [f"https://example.com/{index}" for index in range(5)]
        await frontier.aclose()

    async def test_priority_still_wins(self, tmp_path: Path) -> None:
        frontier = a_frontier(tmp_path / "f.db")
        await frontier.enqueue(an_entry("https://example.com/low", priority=CrawlPriority.LOW))
        await frontier.enqueue(an_entry("https://example.com/high", priority=CrawlPriority.HIGH))

        first = await frontier.dequeue()

        assert first is not None
        assert first.url == URL("https://example.com/high")
        await frontier.aclose()

    async def test_ageing_still_promotes(self, tmp_path: Path) -> None:
        # The formula belongs to the in-memory frontier and durability must
        # not disturb it. At one cycle per level a LOW entry reaches HIGH
        # after two dispatches, and from then on beats every URL queued after
        # it — so it goes third, ahead of two of the four HIGH arrivals.
        frontier = a_frontier(tmp_path / "f.db", aging=1)
        await frontier.enqueue(an_entry("https://example.com/low", priority=CrawlPriority.LOW))
        for index in range(4):
            await frontier.enqueue(
                an_entry(f"https://example.com/high-{index}", priority=CrawlPriority.HIGH)
            )

        dispatched = await drain(frontier)

        assert dispatched.index("https://example.com/low") == 2
        await frontier.aclose()

    async def test_it_dispatches_exactly_as_the_in_memory_frontier_does(
        self, tmp_path: Path
    ) -> None:
        # The equivalence claim, checked directly: the same operations
        # against both implementations must produce the same dispatch order.
        entries = [
            an_entry("https://example.com/a", priority=CrawlPriority.LOW),
            an_entry("https://example.com/b", priority=CrawlPriority.HIGH),
            an_entry("https://example.com/c"),
            an_entry("https://example.com/d", priority=CrawlPriority.HIGH),
            an_entry("https://example.com/e", priority=CrawlPriority.LOW),
        ]
        durable = a_frontier(tmp_path / "f.db", aging=3)
        memory = LocalFrontier(a_config(aging=3), clock=FakeClock(START))
        for entry in entries:
            await durable.enqueue(entry)
            await memory.enqueue(entry)

        durable_order = await drain(durable)
        memory_order: list[str] = []
        while (dispatched := await memory.dequeue()) is not None:
            memory_order.append(dispatched.url.value)

        assert durable_order == memory_order
        await durable.aclose()


class TestTake:
    async def test_a_candidate_can_be_taken_out_of_order(self, tmp_path: Path) -> None:
        frontier = a_frontier(tmp_path / "f.db")
        await frontier.enqueue(an_entry("https://a.example/"))
        await frontier.enqueue(an_entry("https://b.example/"))
        candidates = await frontier.peek_candidates(2)

        taken = await frontier.take(candidates[1])

        assert taken is not None
        assert taken.url == URL("https://b.example/")
        assert await frontier.size() == 1
        await frontier.aclose()

    async def test_taking_a_stale_candidate_returns_nothing(self, tmp_path: Path) -> None:
        frontier = a_frontier(tmp_path / "f.db")
        await frontier.enqueue(an_entry("https://a.example/"))
        candidate = (await frontier.peek_candidates(1))[0]
        await frontier.take(candidate)

        assert await frontier.take(candidate) is None
        await frontier.aclose()

    async def test_a_taken_entry_does_not_come_back_as_pending(self, tmp_path: Path) -> None:
        path = tmp_path / "f.db"
        frontier = a_frontier(path)
        await frontier.enqueue(an_entry("https://a.example/"))
        await frontier.enqueue(an_entry("https://b.example/"))
        await frontier.dequeue()
        await frontier.aclose()

        restarted = a_frontier(path)
        result = await restarted.recover()

        # Both come back — one pending, one reclaimed from in-flight — and
        # the reclaimed one is reported separately.
        assert result.pending_recovered == 1
        assert result.in_flight_reclaimed == 1
        await restarted.aclose()


class TestDuplicates:
    async def test_re_recording_a_url_keeps_its_original_position(self, tmp_path: Path) -> None:
        path = tmp_path / "f.db"
        store = SqliteFrontierStore(path)
        store.record_enqueued(an_entry("https://a.example/"))
        store.record_enqueued(an_entry("https://b.example/"))
        store.record_enqueued(an_entry("https://a.example/", depth=9))

        result = store.recover()

        assert [entry.url.value for entry in result.entries] == [
            "https://a.example/",
            "https://b.example/",
        ]
        # The newer payload won even though the position did not move.
        assert result.entries[0].depth == 9
        store.close()

    async def test_the_journal_holds_one_row_per_url(self, tmp_path: Path) -> None:
        store = SqliteFrontierStore(tmp_path / "f.db")
        for _ in range(5):
            store.record_enqueued(an_entry("https://a.example/"))

        assert store.pending_count() == 1
        store.close()


# ---------------------------------------------------------------------------
# Unit: the store itself
# ---------------------------------------------------------------------------


class TestTheStore:
    def test_it_creates_missing_directories(self, tmp_path: Path) -> None:
        store = SqliteFrontierStore(tmp_path / "deep" / "nested" / "f.db")

        assert (tmp_path / "deep" / "nested" / "f.db").exists()
        store.close()

    def test_it_refuses_a_path_it_cannot_open(self, tmp_path: Path) -> None:
        # A directory where a file belongs: the failure is raised rather than
        # degraded to in-memory, because a node told to be durable and
        # silently running without durability is the worst of both.
        target = tmp_path / "not-a-database"
        target.mkdir()

        with pytest.raises(PersistenceError, match="cannot open"):
            SqliteFrontierStore(target)

    def test_it_refuses_a_journal_from_a_newer_build(self, tmp_path: Path) -> None:
        path = tmp_path / "f.db"
        SqliteFrontierStore(path).close()
        connection = sqlite3.connect(path)
        connection.execute(
            "UPDATE meta SET value = ? WHERE key = 'schema_version'",
            (str(FRONTIER_SCHEMA_VERSION + 1),),
        )
        connection.commit()
        connection.close()

        with pytest.raises(PersistenceError, match="newer version"):
            SqliteFrontierStore(path)

    def test_a_corrupt_row_is_refused_rather_than_skipped(self, tmp_path: Path) -> None:
        # Silently dropping queued work because it did not parse is exactly
        # the loss durability exists to prevent.
        path = tmp_path / "f.db"
        store = SqliteFrontierStore(path)
        store.record_enqueued(an_entry("https://a.example/"))
        store.close()
        connection = sqlite3.connect(path)
        connection.execute("UPDATE pending SET payload = 'not json'")
        connection.commit()
        connection.close()

        with pytest.raises(PersistenceError, match="cannot be read as queued work"):
            SqliteFrontierStore(path).recover()

    def test_every_entry_field_survives_the_round_trip(self, tmp_path: Path) -> None:
        store = SqliteFrontierStore(tmp_path / "f.db")
        original = an_entry(
            "https://example.com/page",
            depth=4,
            priority=CrawlPriority.LOW,
            parent="https://example.com/",
            at=START + timedelta(seconds=37),
        )
        store.record_enqueued(original)

        recovered = store.recover().entries[0]

        assert recovered == original
        store.close()

    def test_in_flight_rows_stay_within_the_retention_bound(self, tmp_path: Path) -> None:
        # Pruning is amortised, so the table is allowed to reach twice the
        # bound between trims. What must hold is that it stays bounded —
        # otherwise the journal grows for the life of the crawl.
        retention = 3
        store = SqliteFrontierStore(tmp_path / "f.db", in_flight_retention=retention)
        for index in range(200):
            entry = an_entry(f"https://example.com/{index}")
            store.record_enqueued(entry)
            store.record_taken(entry)

        assert store.in_flight_count() <= 2 * retention
        store.close()

    def test_recent_dispatches_are_the_ones_kept(self, tmp_path: Path) -> None:
        retention = 4
        store = SqliteFrontierStore(tmp_path / "f.db", in_flight_retention=retention)
        for index in range(40):
            entry = an_entry(f"https://example.com/{index}")
            store.record_enqueued(entry)
            store.record_taken(entry)

        restored = {entry.url.value for entry in store.recover().entries}

        # Whatever survived is from the tail of the run, which is where a
        # genuinely unfinished iteration would be.
        assert restored
        assert all(int(url.rsplit("/", 1)[1]) >= 40 - 2 * retention for url in restored)
        store.close()

    def test_recovery_is_idempotent(self, tmp_path: Path) -> None:
        # A failed startup must be retryable without the second attempt
        # finding an empty queue.
        store = SqliteFrontierStore(tmp_path / "f.db")
        store.record_enqueued(an_entry("https://a.example/"))

        first = store.recover()
        second = store.recover()

        assert [entry.url for entry in first.entries] == [entry.url for entry in second.entries]
        store.close()

    def test_it_reports_its_own_size(self, tmp_path: Path) -> None:
        store = SqliteFrontierStore(tmp_path / "f.db")
        store.record_enqueued(an_entry("https://a.example/"))

        assert store.storage_bytes() > 0
        store.close()

    def test_closing_twice_is_safe(self, tmp_path: Path) -> None:
        store = SqliteFrontierStore(tmp_path / "f.db")

        store.close()
        store.close()


# ---------------------------------------------------------------------------
# Integration: restart and crash
# ---------------------------------------------------------------------------


class TestSurvivingARestart:
    async def test_queued_work_survives_a_clean_shutdown(self, tmp_path: Path) -> None:
        path = tmp_path / "f.db"
        frontier = a_frontier(path)
        for index in range(4):
            await frontier.enqueue(an_entry(f"https://example.com/{index}"))
        await frontier.aclose()

        restarted = a_frontier(path)
        result = await restarted.recover()

        assert result.total == 4
        assert await restarted.size() == 4
        await restarted.aclose()

    async def test_multiple_urls_come_back_in_the_same_order(self, tmp_path: Path) -> None:
        path = tmp_path / "f.db"
        frontier = a_frontier(path)
        urls = [f"https://example.com/{index}" for index in range(12)]
        for url in urls:
            await frontier.enqueue(an_entry(url))
        await frontier.aclose()

        restarted = a_frontier(path)
        await restarted.recover()

        assert await drain(restarted) == urls
        await restarted.aclose()

    async def test_priorities_survive_the_restart(self, tmp_path: Path) -> None:
        path = tmp_path / "f.db"
        frontier = a_frontier(path)
        await frontier.enqueue(an_entry("https://low.example/", priority=CrawlPriority.LOW))
        await frontier.enqueue(an_entry("https://high.example/", priority=CrawlPriority.HIGH))
        await frontier.aclose()

        restarted = a_frontier(path)
        await restarted.recover()

        assert await drain(restarted) == ["https://high.example/", "https://low.example/"]
        await restarted.aclose()

    async def test_a_partly_drained_queue_resumes_where_it_stopped(self, tmp_path: Path) -> None:
        path = tmp_path / "f.db"
        frontier = a_frontier(path)
        for index in range(6):
            await frontier.enqueue(an_entry(f"https://example.com/{index}"))
        await frontier.dequeue()
        await frontier.dequeue()
        await frontier.aclose()

        restarted = a_frontier(path)
        await restarted.recover()
        remaining = await drain(restarted)

        # The four never dispatched, plus the two that were in flight when
        # the process ended — at-least-once, and the reason nothing is lost.
        assert set(remaining) == {f"https://example.com/{index}" for index in range(6)}
        await restarted.aclose()

    async def test_an_empty_queue_recovers_to_an_empty_queue(self, tmp_path: Path) -> None:
        path = tmp_path / "f.db"
        a_frontier(path)

        restarted = a_frontier(path)
        result = await restarted.recover()

        assert result.total == 0
        assert result.recovered_anything is False
        assert "nothing was queued" in result.summary()
        await restarted.aclose()

    async def test_recovery_stops_at_capacity(self, tmp_path: Path) -> None:
        # A node given a smaller frontier than the journal holds starts with
        # what it agreed to hold rather than refusing to start.
        path = tmp_path / "f.db"
        frontier = a_frontier(path, max_size=10)
        for index in range(10):
            await frontier.enqueue(an_entry(f"https://example.com/{index}"))
        await frontier.aclose()

        restarted = a_frontier(path, max_size=4)
        await restarted.recover()

        assert await restarted.size() == 4
        await restarted.aclose()


class TestSurvivingACrash:
    async def test_work_survives_a_process_that_never_closed(self, tmp_path: Path) -> None:
        # No aclose(): exactly what a killed process leaves behind.
        path = tmp_path / "f.db"
        frontier = a_frontier(path)
        for index in range(5):
            await frontier.enqueue(an_entry(f"https://example.com/{index}"))

        restarted = a_frontier(path)
        result = await restarted.recover()

        assert result.total == 5
        await restarted.aclose()

    async def test_a_url_in_flight_at_the_crash_is_restored(self, tmp_path: Path) -> None:
        # The failure this design exists to prevent: dequeued, being fetched,
        # process dies. Deduplication has already recorded the URL, so if the
        # frontier forgets it no later page can reintroduce it.
        path = tmp_path / "f.db"
        frontier = a_frontier(path)
        await frontier.enqueue(an_entry("https://example.com/in-flight"))
        taken = await frontier.dequeue()
        assert taken is not None

        restarted = a_frontier(path)
        result = await restarted.recover()

        assert result.in_flight_reclaimed == 1
        assert await drain(restarted) == ["https://example.com/in-flight"]
        await restarted.aclose()

    # A crash does not close its files, which is the whole point of the
    # simulation: the test abandons connections deliberately rather than
    # closing them, and CPython notices on collection. Visible only under
    # coverage, which changes when collection happens. Filtered here rather
    # than globally so a genuine leak anywhere else still shows up.
    @pytest.mark.filterwarnings("ignore:unclosed database:ResourceWarning")
    async def test_a_crash_mid_crawl_leaves_the_remaining_work(self, tmp_path: Path) -> None:
        path = tmp_path / "f.db"
        frontier = a_frontier(path)
        for index in range(10):
            await frontier.enqueue(an_entry(f"https://example.com/{index}"))
        # Three pages crawled, then the process dies.
        for _ in range(3):
            await frontier.dequeue()

        restarted = a_frontier(path)
        await restarted.recover()
        remaining = await drain(restarted)

        assert len(remaining) == 10
        assert len(set(remaining)) == 10
        await restarted.aclose()

    async def test_nothing_is_queued_twice_after_recovery(self, tmp_path: Path) -> None:
        path = tmp_path / "f.db"
        frontier = a_frontier(path)
        for index in range(8):
            await frontier.enqueue(an_entry(f"https://example.com/{index}"))
        await frontier.dequeue()

        restarted = a_frontier(path)
        await restarted.recover()
        recovered = await drain(restarted)

        assert len(recovered) == len(set(recovered))
        await restarted.aclose()

    async def test_a_restart_after_a_restart_still_works(self, tmp_path: Path) -> None:
        path = tmp_path / "f.db"
        first = a_frontier(path)
        await first.enqueue(an_entry("https://example.com/a"))
        await first.aclose()

        second = a_frontier(path)
        await second.recover()
        await second.enqueue(an_entry("https://example.com/b"))
        await second.aclose()

        third = a_frontier(path)
        await third.recover()

        assert await drain(third) == ["https://example.com/a", "https://example.com/b"]
        await third.aclose()


class TestReporting:
    async def test_it_counts_what_passed_through(self, tmp_path: Path) -> None:
        frontier = a_frontier(tmp_path / "f.db")
        for index in range(3):
            await frontier.enqueue(an_entry(f"https://example.com/{index}"))
        await frontier.dequeue()

        assert frontier.enqueued_total == 3
        assert frontier.dequeued_total == 1
        await frontier.aclose()

    async def test_recovery_is_reported(self, tmp_path: Path) -> None:
        path = tmp_path / "f.db"
        frontier = a_frontier(path)
        await frontier.enqueue(an_entry("https://a.example/"))
        await frontier.enqueue(an_entry("https://b.example/"))
        await frontier.dequeue()
        await frontier.aclose()

        restarted = a_frontier(path)
        result = await restarted.recover()

        assert result.total == 2
        assert result.in_flight_reclaimed == 1
        assert result.duration_seconds >= 0.0
        assert "recovered 2 URL(s)" in result.summary()
        assert restarted.recovery is result
        await restarted.aclose()

    async def test_it_reports_where_it_stores_things(self, tmp_path: Path) -> None:
        path = tmp_path / "f.db"
        frontier = a_frontier(path)

        assert frontier.storage_path == str(path)
        assert frontier.storage_bytes() > 0
        assert "DurableFrontier" in repr(frontier)
        await frontier.aclose()


# ---------------------------------------------------------------------------
# Integration: a crawl that stops and resumes
# ---------------------------------------------------------------------------


class TestACrawlResumes:
    async def test_a_restart_continues_the_crawl(self, tmp_path: Path) -> None:
        # The milestone's success criterion, end to end: crawl part of a
        # site, stop, restart against the same journal and the same seen-URL
        # filter, and finish it. The filter is shared because in production it
        # is in Redis and outlives the process — which is exactly what makes
        # losing the frontier unrecoverable, and recovering it sufficient.
        path = tmp_path / "frontier.db"
        site = a_site(pages=12)
        seen = InMemoryBloomRepository()

        first = Harness(site, durable_path=path, repository=seen)
        await first.seed("https://example.com/page-0")
        for _ in range(4):
            await first.service.crawl_once()
        crawled_before = list(site.fetched)
        await _close(first)

        second = Harness(site, durable_path=path, repository=seen)
        await _recover(second)
        await second.drain()

        assert len(crawled_before) == 4
        assert sorted(set(site.fetched)) == sorted(
            f"https://example.com/page-{index}" for index in range(12)
        )

    async def test_a_restart_crawls_nothing_twice_beyond_what_was_in_flight(
        self, tmp_path: Path
    ) -> None:
        path = tmp_path / "frontier.db"
        site = a_site(pages=10)
        seen = InMemoryBloomRepository()

        first = Harness(site, durable_path=path, repository=seen)
        await first.seed("https://example.com/page-0")
        for _ in range(3):
            await first.service.crawl_once()
        await _close(first)

        second = Harness(site, durable_path=path, repository=seen)
        await _recover(second)
        await second.drain()

        # Ten distinct pages, and the only repeats are the ones the journal
        # deliberately restored as possibly-unfinished.
        assert len(set(site.fetched)) == 10
        assert len(site.fetched) - len(set(site.fetched)) <= 3

    async def test_without_durability_a_restart_loses_the_queue(self, tmp_path: Path) -> None:
        # The control case, and the reason this milestone exists. Same crawl,
        # no journal: the restarted node has nothing queued, and the shared
        # filter means no page can reintroduce what was lost.
        site = a_site(pages=12)
        seen = InMemoryBloomRepository()

        first = Harness(site, repository=seen)
        await first.seed("https://example.com/page-0")
        for _ in range(4):
            await first.service.crawl_once()

        second = Harness(site, repository=seen)
        await second.drain()

        assert await second.frontier.size() == 0
        assert len(set(site.fetched)) < 12

    async def test_the_crawl_survives_a_hard_stop(self, tmp_path: Path) -> None:
        # No close at all — a killed process — and the work still resumes.
        path = tmp_path / "frontier.db"
        site = a_site(pages=8)
        seen = InMemoryBloomRepository()

        first = Harness(site, durable_path=path, repository=seen)
        await first.seed("https://example.com/page-0")
        for _ in range(2):
            await first.service.crawl_once()

        second = Harness(site, durable_path=path, repository=seen)
        await _recover(second)
        await second.drain()

        assert sorted(set(site.fetched)) == sorted(
            f"https://example.com/page-{index}" for index in range(8)
        )


async def _close(harness: Harness) -> None:
    """Close a harness's journal, as an orderly shutdown would."""
    frontier = harness.frontier
    assert isinstance(frontier, DurableFrontier)
    await frontier.aclose()


async def _recover(harness: Harness) -> None:
    """Recover a harness's journalled work, as startup would."""
    frontier = harness.frontier
    assert isinstance(frontier, DurableFrontier)
    await frontier.recover()


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------


class TestConfiguration:
    def test_durability_is_off_unless_asked_for(self) -> None:
        config = ConfigLoader(MappingConfigSource({})).load()

        assert config.frontier.durable is False

    def test_it_reads_the_durability_settings(self) -> None:
        config = ConfigLoader(
            MappingConfigSource(
                {
                    "CRAWLER_FRONTIER_DURABLE": "true",
                    "CRAWLER_FRONTIER_PATH": "/var/lib/crawler/frontier.db",
                    "CRAWLER_FRONTIER_SYNCHRONOUS": "FULL",
                    "CRAWLER_FRONTIER_IN_FLIGHT_RETENTION": "512",
                }
            )
        ).load()

        assert config.frontier.durable is True
        assert config.frontier.storage_path == "/var/lib/crawler/frontier.db"
        assert config.frontier.synchronous == "full"
        assert config.frontier.in_flight_retention == 512

    def test_an_unknown_synchronous_level_is_refused(self) -> None:
        # `off` in particular: SQLite accepts it and it survives neither a
        # crash nor a power cut, which is not durability by any reading.
        with pytest.raises(ConfigurationError, match="synchronous"):
            ConfigLoader(
                MappingConfigSource(
                    {"CRAWLER_FRONTIER_DURABLE": "true", "CRAWLER_FRONTIER_SYNCHRONOUS": "off"}
                )
            ).load()

    def test_an_empty_path_is_refused_when_durable(self) -> None:
        with pytest.raises(ConfigurationError, match="storage_path"):
            ConfigLoader(
                MappingConfigSource(
                    {"CRAWLER_FRONTIER_DURABLE": "true", "CRAWLER_FRONTIER_PATH": "  "}
                )
            ).load()

    def test_a_retention_of_none_is_refused(self) -> None:
        with pytest.raises(ConfigurationError, match="in_flight_retention"):
            ConfigLoader(MappingConfigSource({"CRAWLER_FRONTIER_IN_FLIGHT_RETENTION": "0"})).load()


# ---------------------------------------------------------------------------
# Architecture: storage stays in infrastructure
# ---------------------------------------------------------------------------


class TestStorageDoesNotLeak:
    def test_the_frontier_port_names_no_storage(self) -> None:
        assert_absent_from_code(
            frontier_port_module, "sqlite", "sqlite3", "SqliteFrontierStore", "durable"
        )

    def test_the_queue_model_names_no_storage(self) -> None:
        assert_absent_from_code(frontier_model_module, "sqlite", "sqlite3", "json", "payload")

    def test_the_crawl_service_knows_nothing_about_persistence(self) -> None:
        assert_absent_from_code(
            crawler_service_module,
            "sqlite",
            "SqliteFrontierStore",
            "DurableFrontier",
            "recover",
            "journal",
        )

    def test_the_scheduler_knows_nothing_about_persistence(self) -> None:
        assert_absent_from_code(
            scheduler_service_module,
            "sqlite",
            "SqliteFrontierStore",
            "DurableFrontier",
            "recover",
            "journal",
        )

    def test_the_durable_frontier_holds_no_crawl_policy(self) -> None:
        # It stores and restores work. It must not know what a domain is,
        # who owns one, whether a URL has been seen, or when one may go out.
        import crawler.infrastructure.scheduling.durable_frontier as module

        assert_absent_from_code(
            module,
            "DomainName",
            "OwnershipResolver",
            "DeduplicationService",
            "RatePolicy",
            "normalize",
        )

    def test_the_store_holds_no_crawl_policy(self) -> None:
        import crawler.infrastructure.persistence.frontier_store as module

        assert_absent_from_code(
            module,
            "DomainName",
            "OwnershipResolver",
            "DeduplicationService",
            "RatePolicy",
            "normalize",
            "effective_priority",
        )

    def test_core_does_not_import_sqlite(self) -> None:
        # The whole-package guard: the domain must still compile with no
        # storage engine present at all.
        import crawler.core as core_package

        package_dir = Path(core_package.__file__ or "").parent
        offenders = [
            source.name
            for source in sorted(package_dir.rglob("*.py"))
            if "sqlite" in code_tokens(source.read_text(encoding="utf-8"))
        ]
        assert offenders == []

    def test_the_application_layer_does_not_import_sqlite(self) -> None:
        import crawler.application as application_package

        package_dir = Path(application_package.__file__ or "").parent
        offenders = [
            source.name
            for source in sorted(package_dir.rglob("*.py"))
            if "sqlite" in code_tokens(source.read_text(encoding="utf-8"))
        ]
        assert offenders == []


class TestTheFrontierPortIsHonoured:
    def test_the_durable_frontier_offers_every_port_method(self) -> None:
        # Structural typing means a missing method is only found when
        # something calls it, which in a crawler could be hours in.
        required = {
            name
            for name, value in vars(frontier_port_module.Frontier).items()
            if not name.startswith("_") and callable(value)
        }

        missing = sorted(name for name in required if not hasattr(DurableFrontier, name))

        assert missing == []

    async def test_it_is_accepted_wherever_a_frontier_is(self, tmp_path: Path) -> None:
        # The substitutability claim, checked by using it as one.
        frontier: frontier_port_module.Frontier = a_frontier(tmp_path / "f.db")

        await frontier.enqueue(an_entry("https://example.com/a"))
        candidates = await frontier.peek_candidates(4)

        assert isinstance(candidates[0], DispatchCandidate)
        assert (await frontier.snapshot()).depth == 1
        await asyncio.sleep(0)
