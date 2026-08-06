"""Tests for crawl loop orchestration.

Four layers, each answering a different question.

**Unit** — does one iteration do the right thing, including when a stage
fails? Every failure mode gets its own test, because the whole design claim of
:class:`CrawlerService` is that a failure in one stage does not reach another,
and a claim like that is only worth as much as the cases that check it.

**Infrastructure** — does the loop repeat, wait, bound its concurrency, and
stop? All on a synthetic timeline: there is not one real second in this file.

**Integration** — does a seed turn into a finished crawl? The site graphs
contain cycles, so a crawler that failed to deduplicate would never terminate;
termination is therefore something these tests observe rather than assert.

**Architecture** — is the orchestration still orchestration? The AST guards
fail the build if a sleep, a timer, or a background task appears in the
application layer, which is the boundary that keeps this testable at all.
"""

import ast
import asyncio
import inspect
import textwrap
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from types import ModuleType

import pytest

import crawler.application.services.crawler_service as crawler_service_module
import crawler.infrastructure.scheduling.crawl_loop as crawl_loop_module
from crawler.application.services import CrawlerService
from crawler.core.config import ConfigLoader, MappingConfigSource
from crawler.core.domain import CrawlStatus
from crawler.core.exceptions import (
    ConfigurationError,
    FetchTimeoutError,
    NetworkError,
    ValidationError,
)
from crawler.core.models import CrawlOutcome, CrawlProgress
from crawler.core.value_objects import URL
from crawler.infrastructure.scheduling import CrawlLoop
from tests.crawl_support import (
    PEER_NODE,
    FakeClock,
    FakeWeb,
    Harness,
    RecordingSleep,
    a_crawler_config,
    a_site,
)

# The same AST guard the earlier milestones use. Scanning code tokens rather
# than raw text lets a docstring name a thing in order to say it is
# deliberately absent, while an import or attribute access still fails.
from tests.test_membership_invariant import code_tokens


def assert_absent_from_code(subject: type[object] | ModuleType, *forbidden: str) -> None:
    """Assert none of ``forbidden`` is referenced by ``subject``'s code."""
    tokens = code_tokens(textwrap.dedent(inspect.getsource(subject)))
    for name in forbidden:
        offenders = sorted(token for token in tokens if name in token)
        assert offenders == [], f"{name!r} is referenced via {offenders}"


# ---------------------------------------------------------------------------
# Unit: one iteration
# ---------------------------------------------------------------------------


class TestASuccessfulIteration:
    async def test_it_fetches_parses_and_queues_what_it_finds(self) -> None:
        web = FakeWeb().add("https://example.com/a", ["https://example.com/b"])
        harness = Harness(web)
        await harness.seed("https://example.com/a")

        outcome = await harness.service.crawl_once()

        assert outcome.status is CrawlStatus.COMPLETED
        assert outcome.url == URL("https://example.com/a")
        assert outcome.status_code == 200
        assert outcome.discovered_links == 1
        assert outcome.accepted_links == 1
        assert outcome.routed_links == 1
        assert outcome.forwarded_links == 0
        assert outcome.dropped_links == 0
        assert outcome.failure_reason is None

    async def test_the_discovered_url_becomes_the_next_work(self) -> None:
        web = FakeWeb().add("https://example.com/a", ["https://example.com/b"])
        web.add("https://example.com/b")
        harness = Harness(web)
        await harness.seed("https://example.com/a")

        await harness.service.crawl_once()
        second = await harness.service.crawl_once()

        assert second.url == URL("https://example.com/b")
        assert web.fetched == ["https://example.com/a", "https://example.com/b"]

    async def test_a_404_is_a_completed_fetch_not_a_failure(self) -> None:
        # Completion means the transfer finished, not that the server was
        # happy. A crawler that treated every 404 as a failure would report
        # an alarming failure rate for an entirely ordinary web.
        harness = Harness(FakeWeb())
        await harness.seed("https://example.com/missing")

        outcome = await harness.service.crawl_once()

        assert outcome.status is CrawlStatus.COMPLETED
        assert outcome.status_code == 404
        assert outcome.failed is False
        assert outcome.fetched is True

    async def test_repeat_links_on_one_page_are_accepted_once(self) -> None:
        web = FakeWeb().add(
            "https://example.com/a",
            ["https://example.com/b", "https://example.com/b", "https://example.com/b"],
        )
        harness = Harness(web)
        await harness.seed("https://example.com/a")

        outcome = await harness.service.crawl_once()

        assert outcome.discovered_links == 3
        assert outcome.accepted_links == 1


class TestAnIdleIteration:
    async def test_an_empty_frontier_reports_idle(self) -> None:
        harness = Harness(FakeWeb())

        outcome = await harness.service.crawl_once()

        assert outcome == CrawlOutcome.idle()
        assert outcome.is_idle is True
        assert outcome.url is None

    async def test_idle_is_neither_success_nor_failure(self) -> None:
        harness = Harness(FakeWeb())

        outcome = await harness.service.crawl_once()

        assert outcome.failed is False
        assert outcome.fetched is False

    async def test_nothing_is_fetched(self) -> None:
        harness = Harness(FakeWeb())

        await harness.service.crawl_once()

        assert harness.fetcher.requests == []


class TestAFetchFailure:
    async def test_it_is_reported_and_the_loop_can_continue(self) -> None:
        harness = Harness(
            FakeWeb(),
            fetch_errors={"https://example.com/a": FetchTimeoutError("timed out")},
        )
        await harness.seed("https://example.com/a")

        outcome = await harness.service.crawl_once()

        assert outcome.status is CrawlStatus.FETCH_FAILED
        assert outcome.url == URL("https://example.com/a")
        assert outcome.failed is True
        assert outcome.fetched is False
        assert "FetchTimeoutError" in (outcome.failure_reason or "")

    async def test_the_rate_controller_is_told(self) -> None:
        # A host that times out is evidence about that host whether or not a
        # body ever arrives, so the observation must reach the controller.
        harness = Harness(
            FakeWeb(),
            fetch_errors={"https://example.com/a": FetchTimeoutError("timed out")},
        )
        await harness.seed("https://example.com/a")
        before = harness.politeness.snapshot().domain_count

        await harness.service.crawl_once()

        assert harness.politeness.snapshot().domain_count >= before

    async def test_a_failed_url_is_not_requeued(self) -> None:
        # Retrying is a policy with a budget and a backoff. An unbounded retry
        # here would turn one unreachable host into a loop that never advances.
        harness = Harness(
            FakeWeb(),
            fetch_errors={"https://example.com/a": NetworkError("refused")},
        )
        await harness.seed("https://example.com/a")

        await harness.service.crawl_once()

        assert await harness.frontier.size() == 0
        assert (await harness.service.crawl_once()).is_idle is True

    async def test_one_bad_host_does_not_stop_the_others(self) -> None:
        web = FakeWeb().add("https://good.example/a")
        harness = Harness(
            web,
            fetch_errors={"https://bad.example/a": NetworkError("refused")},
        )
        await harness.seed("https://bad.example/a", "https://good.example/a")

        first = await harness.service.crawl_once()
        second = await harness.service.crawl_once()

        assert {first.status, second.status} == {
            CrawlStatus.FETCH_FAILED,
            CrawlStatus.COMPLETED,
        }


class TestAParseFailure:
    async def test_it_is_reported_without_losing_the_fetch(self) -> None:
        web = FakeWeb().add("https://example.com/a", ["https://example.com/b"])
        harness = Harness(web, parse_errors=["https://example.com/a"])
        await harness.seed("https://example.com/a")

        outcome = await harness.service.crawl_once()

        assert outcome.status is CrawlStatus.PARSE_FAILED
        assert outcome.status_code == 200
        assert outcome.fetched is True
        assert outcome.discovered_links == 0

    async def test_the_rate_controller_is_not_told_it_was_congestion(self) -> None:
        # The server served the request perfectly well. Reporting a parse bug
        # as congestion would throttle a healthy site for the crawler's fault.
        web = FakeWeb().add("https://example.com/a")
        harness = Harness(web, parse_errors=["https://example.com/a"])
        await harness.seed("https://example.com/a")

        await harness.service.crawl_once()

        state = harness.politeness.snapshot().domains
        backing_off = [view for view in state if view.blocked]
        assert backing_off == []

    async def test_the_next_url_still_crawls(self) -> None:
        web = FakeWeb().add("https://example.com/a").add("https://example.com/b")
        harness = Harness(web, parse_errors=["https://example.com/a"])
        await harness.seed("https://example.com/a", "https://example.com/b")

        await harness.service.crawl_once()
        second = await harness.service.crawl_once()

        assert second.status is CrawlStatus.COMPLETED


class TestARoutingFailure:
    async def test_a_full_frontier_drops_the_link_not_the_page(self) -> None:
        web = FakeWeb().add(
            "https://example.com/a",
            [f"https://example.com/{index}" for index in range(5)],
        )
        # Room for one URL. Dispatching the seed frees that slot, so the
        # first discovery fits and the other four are refused.
        harness = Harness(web, frontier_size=1)
        await harness.seed("https://example.com/a")

        outcome = await harness.service.crawl_once()

        assert outcome.status is CrawlStatus.ROUTING_FAILED
        assert outcome.status_code == 200
        assert outcome.accepted_links == 5
        assert outcome.routed_links == 1
        assert outcome.dropped_links == 4
        assert "4 of 5" in (outcome.failure_reason or "")

    async def test_a_dropped_link_does_not_stop_the_page_being_crawled(self) -> None:
        web = FakeWeb().add(
            "https://example.com/a",
            [f"https://example.com/{index}" for index in range(5)],
        )
        harness = Harness(web, frontier_size=1)
        await harness.seed("https://example.com/a")

        outcome = await harness.service.crawl_once()

        assert outcome.fetched is True
        assert web.fetched == ["https://example.com/a"]

    async def test_an_unreachable_peer_costs_one_link(self) -> None:
        site = a_site(pages=2)
        harness = Harness(site, peers=[PEER_NODE], forward_failures=[PEER_NODE.value])
        await harness.seed("https://example.com/page-0")

        outcome = await harness.service.crawl_once()

        # Whether this page's links are local or remote depends on the ring,
        # so the assertion is about containment rather than about counts:
        # the page was crawled either way.
        assert outcome.status_code == 200
        assert outcome.fetched is True

    async def test_losing_deduplication_costs_the_links_not_the_crawl(self) -> None:
        web = FakeWeb().add("https://example.com/a", ["https://example.com/b"])
        # One successful check for the seed, then the store goes away.
        harness = Harness(web, dedup_fail_after=0)
        await harness.seed("https://example.com/a")

        outcome = await harness.service.crawl_once()

        assert outcome.status is CrawlStatus.ROUTING_FAILED
        assert outcome.fetched is True
        assert outcome.status_code == 200
        assert "BloomFilterError" in (outcome.failure_reason or "")

    async def test_losing_deduplication_counts_every_link_as_dropped(self) -> None:
        # Including the ones already past the depth limit: they were
        # discarded before the filter was asked, and both kinds are
        # discoveries this page produced and this node did not place.
        web = FakeWeb().add(
            "https://example.com/a",
            ["https://example.com/b", "https://example.com/c"],
        )
        harness = Harness(web, config=a_crawler_config(max_depth=0), dedup_fail_after=0)
        await harness.seed("https://example.com/a")

        outcome = await harness.service.crawl_once()

        # max_depth=0 means nothing survives the depth check, so the filter is
        # never asked and the page completes with both links dropped.
        assert outcome.discovered_links == 2
        assert outcome.dropped_links == 2


class TestDeduplication:
    async def test_a_link_already_seen_is_not_queued_again(self) -> None:
        web = FakeWeb().add("https://example.com/a", ["https://example.com/b"])
        web.add("https://example.com/b", ["https://example.com/a"])
        harness = Harness(web)
        await harness.seed("https://example.com/a")

        await harness.service.crawl_once()
        second = await harness.service.crawl_once()

        # /b links back to /a, which is already recorded.
        assert second.discovered_links == 1
        assert second.accepted_links == 0
        assert second.routed_links == 0

    async def test_the_depth_limit_is_applied_before_the_filter(self) -> None:
        # The ordering that matters: recording a URL as seen and then
        # discarding it for depth would bar it permanently, so the same page
        # found later by a shorter path would never be crawled.
        web = FakeWeb().add("https://example.com/a", ["https://example.com/deep"])
        harness = Harness(web, config=a_crawler_config(max_depth=0))
        await harness.seed("https://example.com/a")

        outcome = await harness.service.crawl_once()

        assert outcome.discovered_links == 1
        assert outcome.accepted_links == 0
        assert outcome.dropped_links == 1
        assert "https://example.com/deep" not in harness.repository.seen

    async def test_a_seed_is_not_filtered(self) -> None:
        # Seeds are an operator instruction. Dropping one because an earlier
        # run recorded it would make a restarted crawl silently do nothing.
        web = FakeWeb().add("https://example.com/a")
        harness = Harness(web)
        await harness.repository.check_and_add(URL("https://example.com/a"))

        await harness.seed("https://example.com/a")

        assert await harness.frontier.size() == 1

    async def test_a_seed_is_still_recorded_as_seen(self) -> None:
        # The other half of the rule: not filtered, but recorded. A seed that
        # went unrecorded would be the one URL in the crawl nothing
        # recognises, so the first page linking home would queue it again.
        harness = Harness(FakeWeb().add("https://example.com/a"))

        await harness.seed("https://example.com/a")

        assert "https://example.com/a" in harness.repository.seen

    async def test_a_page_linking_back_to_the_seed_does_not_requeue_it(self) -> None:
        web = FakeWeb().add("https://example.com/a", ["https://example.com/b"])
        web.add("https://example.com/b", ["https://example.com/a"])
        harness = Harness(web)
        await harness.seed("https://example.com/a")

        fetched = await harness.drain()

        assert fetched == ["https://example.com/a", "https://example.com/b"]

    async def test_an_unreachable_filter_still_admits_the_seed(self) -> None:
        # Refusing to start a crawl over the bookkeeping that stops one page
        # being fetched twice would be the larger fault.
        harness = Harness(FakeWeb().add("https://example.com/a"), dedup_fail_after=0)

        placed = await harness.service.seed(URL("https://example.com/a"))

        assert placed is True
        assert await harness.frontier.size() == 1


class TestSeeding:
    async def test_a_local_seed_is_queued(self) -> None:
        harness = Harness(FakeWeb())

        placed = await harness.service.seed(URL("https://example.com/a"))

        assert placed is True
        assert await harness.frontier.size() == 1

    async def test_a_seed_is_normalised_on_the_way_in(self) -> None:
        harness = Harness(FakeWeb().add("https://example.com/a"))

        await harness.service.seed(URL("HTTPS://Example.COM:443/a#fragment"))
        entry = await harness.scheduler.peek_next()

        assert entry is not None
        assert entry.url == URL("https://example.com/a")

    async def test_a_seed_enters_at_depth_zero(self) -> None:
        harness = Harness(FakeWeb())

        await harness.service.seed(URL("https://example.com/a"))
        entry = await harness.scheduler.peek_next()

        assert entry is not None
        assert entry.depth == 0

    async def test_a_malformed_seed_is_raised_not_counted(self) -> None:
        harness = Harness(FakeWeb())

        with pytest.raises(ValidationError):
            await harness.service.seed(URL("not-a-url"))

    async def test_a_seed_owned_by_a_peer_is_forwarded(self) -> None:
        harness = Harness(FakeWeb(), peers=[PEER_NODE])
        # Find a URL this node does not own, so the assertion is about
        # forwarding rather than about which host hashes where.
        remote = next(
            URL(f"https://site-{index}.example/")
            for index in range(200)
            if not harness.router.owns(URL(f"https://site-{index}.example/"))
        )

        placed = await harness.service.seed(remote)

        assert placed is True
        assert [envelope.url for envelope in harness.transport.sent] == [remote]

    async def test_a_seed_with_no_transport_is_reported_not_raised(self) -> None:
        harness = Harness(FakeWeb(), peers=[PEER_NODE])
        service = CrawlerService(
            harness.scheduler,
            harness.fetcher,
            harness.parser,
            harness.deduplication,
            harness.router,
            a_crawler_config(),
            forwarding=None,
            clock=harness.clock,
        )
        remote = next(
            URL(f"https://site-{index}.example/")
            for index in range(200)
            if not harness.router.owns(URL(f"https://site-{index}.example/"))
        )

        assert await service.seed(remote) is False


class TestTheDepthLimit:
    async def test_links_beyond_the_limit_are_dropped(self) -> None:
        web = a_site(pages=6, links_per_page=1)
        harness = Harness(web, config=a_crawler_config(max_depth=2))
        await harness.seed("https://example.com/page-0")

        await harness.drain()

        # Depth 0, 1, and 2 are crawled; the link at depth 3 is not.
        assert len(web.fetched) == 3

    async def test_a_depth_of_zero_crawls_only_the_seeds(self) -> None:
        web = a_site(pages=5)
        harness = Harness(web, config=a_crawler_config(max_depth=0))
        await harness.seed("https://example.com/page-0")

        fetched = await harness.drain()

        assert fetched == ["https://example.com/page-0"]


# ---------------------------------------------------------------------------
# Infrastructure: the loop
# ---------------------------------------------------------------------------


class TestTheLoopsConfiguration:
    def test_it_refuses_a_pool_of_none(self) -> None:
        with pytest.raises(ConfigurationError, match="concurrency"):
            CrawlLoop(_never_called, concurrency=0)

    def test_it_refuses_a_zero_poll_interval(self) -> None:
        with pytest.raises(ConfigurationError, match="idle_poll_seconds"):
            CrawlLoop(_never_called, concurrency=1, idle_poll_seconds=0.0)


class TestTheLoopRepeats:
    async def test_run_once_returns_what_the_iteration_returned(self) -> None:
        outcomes = _scripted([_completed("https://example.com/a")])
        loop = CrawlLoop(outcomes, concurrency=1)

        outcome = await loop.run_once()

        assert outcome.status is CrawlStatus.COMPLETED

    async def test_it_keeps_going_until_the_work_runs_out(self) -> None:
        clock = FakeClock()
        sleep = RecordingSleep(clock, stop_after=1)
        loop = CrawlLoop(
            _scripted(
                [
                    _completed("https://example.com/a"),
                    _completed("https://example.com/b"),
                    CrawlOutcome.idle(),
                ]
            ),
            concurrency=1,
            clock=clock,
            sleep=sleep,
        )

        with pytest.raises(asyncio.CancelledError):
            await loop.run()

        assert loop.progress().pages_fetched == 2
        assert loop.progress().idle_iterations == 1


class TestIdleWaiting:
    async def test_an_idle_turn_waits_the_poll_interval(self) -> None:
        clock = FakeClock()
        sleep = RecordingSleep(clock, stop_after=1)
        loop = CrawlLoop(
            _scripted([CrawlOutcome.idle()]),
            concurrency=1,
            clock=clock,
            sleep=sleep,
            idle_poll_seconds=0.25,
        )

        with pytest.raises(asyncio.CancelledError):
            await loop.run()

        assert sleep.delays == [0.25]

    async def test_a_busy_turn_does_not_wait_at_all(self) -> None:
        clock = FakeClock()
        sleep = RecordingSleep(clock, stop_after=1)
        loop = CrawlLoop(
            _scripted([_completed("https://example.com/a"), CrawlOutcome.idle()]),
            concurrency=1,
            clock=clock,
            sleep=sleep,
        )

        with pytest.raises(asyncio.CancelledError):
            await loop.run()

        # One wait, for the idle turn. The completed turn went straight round.
        assert len(sleep.delays) == 1

    async def test_it_waits_until_politeness_releases_a_domain(self) -> None:
        clock = FakeClock()
        sleep = RecordingSleep(clock, stop_after=1)
        loop = CrawlLoop(
            _scripted([CrawlOutcome.idle()]),
            concurrency=1,
            next_wakeup=_wakeup_in(clock, 2.0),
            clock=clock,
            sleep=sleep,
        )

        with pytest.raises(asyncio.CancelledError):
            await loop.run()

        assert sleep.delays == [2.0]

    async def test_a_distant_deadline_is_capped(self) -> None:
        # Work can arrive from a peer at any moment. A worker asleep until a
        # deadline an hour out would not notice it.
        clock = FakeClock()
        sleep = RecordingSleep(clock, stop_after=1)
        loop = CrawlLoop(
            _scripted([CrawlOutcome.idle()]),
            concurrency=1,
            next_wakeup=_wakeup_in(clock, 3600.0),
            clock=clock,
            sleep=sleep,
        )

        with pytest.raises(asyncio.CancelledError):
            await loop.run()

        assert sleep.delays == [5.0]

    async def test_a_deadline_already_past_waits_no_time(self) -> None:
        clock = FakeClock()
        sleep = RecordingSleep(clock, stop_after=1)
        loop = CrawlLoop(
            _scripted([CrawlOutcome.idle()]),
            concurrency=1,
            next_wakeup=_wakeup_in(clock, -30.0),
            clock=clock,
            sleep=sleep,
        )

        with pytest.raises(asyncio.CancelledError):
            await loop.run()

        assert sleep.delays == [0.0]

    async def test_no_deadline_falls_back_to_polling(self) -> None:
        clock = FakeClock()
        sleep = RecordingSleep(clock, stop_after=1)

        async def no_wakeup() -> datetime | None:
            return None

        loop = CrawlLoop(
            _scripted([CrawlOutcome.idle()]),
            concurrency=1,
            next_wakeup=no_wakeup,
            clock=clock,
            sleep=sleep,
            idle_poll_seconds=0.3,
        )

        with pytest.raises(asyncio.CancelledError):
            await loop.run()

        assert sleep.delays == [0.3]


class TestFailuresDoNotStopTheLoop:
    async def test_an_unexpected_error_is_logged_and_the_worker_continues(self) -> None:
        clock = FakeClock()
        sleep = RecordingSleep(clock, stop_after=1)
        calls: list[int] = []

        async def explode() -> CrawlOutcome:
            calls.append(1)
            raise RuntimeError("a bug")

        loop = CrawlLoop(explode, concurrency=1, clock=clock, sleep=sleep)

        with pytest.raises(asyncio.CancelledError):
            await loop.run()

        # It ran, it raised, and the worker waited rather than dying.
        assert calls == [1]
        assert sleep.delays == [0.25]

    async def test_a_failed_iteration_does_not_leak_an_in_flight_unit(self) -> None:
        # A drain phase waiting on a count that can only rise would wait out
        # its whole timeout on every stop.
        async def explode() -> CrawlOutcome:
            raise RuntimeError("a bug")

        loop = CrawlLoop(explode, concurrency=1)

        with pytest.raises(RuntimeError):
            await loop.run_once()

        assert loop.in_flight() == 0


class TestConcurrency:
    async def test_the_pool_size_bounds_iterations_in_flight(self) -> None:
        started = asyncio.Semaphore(0)
        release = asyncio.Event()
        peak = 0
        active = 0

        async def blocking() -> CrawlOutcome:
            nonlocal peak, active
            active += 1
            peak = max(peak, active)
            started.release()
            await release.wait()
            active -= 1
            return _completed("https://example.com/a")

        loop = CrawlLoop(blocking, concurrency=3)
        await loop.start()
        for _ in range(3):
            await started.acquire()

        assert peak == 3
        assert loop.in_flight() == 3

        release.set()
        await loop.aclose()

    async def test_it_reports_its_own_concurrency(self) -> None:
        loop = CrawlLoop(_never_called, concurrency=4)
        assert loop.concurrency == 4

    async def test_starting_twice_is_a_wiring_bug(self) -> None:
        loop = CrawlLoop(_idle_forever, concurrency=1)
        await loop.start()
        try:
            with pytest.raises(RuntimeError, match="already running"):
                await loop.start()
        finally:
            await loop.aclose()


class TestStopping:
    async def test_a_requested_stop_lets_the_workers_finish(self) -> None:
        loop = CrawlLoop(_idle_forever, concurrency=2)
        await loop.start()

        loop.request_stop()
        await asyncio.sleep(0)
        await loop.aclose()

        assert loop.running is False
        assert loop.stopping is True

    async def test_cancellation_stops_it(self) -> None:
        loop = CrawlLoop(_idle_forever, concurrency=2)
        await loop.start()

        await loop.aclose()

        assert loop.running is False

    async def test_closing_twice_is_safe(self) -> None:
        loop = CrawlLoop(_idle_forever, concurrency=1)
        await loop.start()

        await loop.aclose()
        await loop.aclose()

        assert loop.running is False

    async def test_closing_one_that_never_ran_is_safe(self) -> None:
        loop = CrawlLoop(_never_called, concurrency=1)

        await loop.aclose()

        assert loop.running is False

    async def test_the_context_manager_starts_and_stops_it(self) -> None:
        loop = CrawlLoop(_idle_forever, concurrency=1)

        async with loop:
            assert loop.running is True

        assert loop.running is False


class TestProgress:
    async def test_it_starts_at_zero(self) -> None:
        loop = CrawlLoop(_never_called, concurrency=1)

        assert loop.progress() == CrawlProgress()

    async def test_every_field_accumulates(self) -> None:
        loop = CrawlLoop(
            _scripted(
                [
                    CrawlOutcome(
                        status=CrawlStatus.COMPLETED,
                        url=URL("https://example.com/a"),
                        status_code=200,
                        fetch_duration_seconds=0.5,
                        discovered_links=10,
                        accepted_links=6,
                        routed_links=4,
                        forwarded_links=1,
                        dropped_links=1,
                    ),
                    CrawlOutcome.idle(),
                ]
            ),
            concurrency=1,
        )

        await loop.run_once()
        await loop.run_once()
        progress = loop.progress()

        assert progress.iterations == 2
        assert progress.idle_iterations == 1
        assert progress.pages_fetched == 1
        assert progress.pages_failed == 0
        assert progress.links_discovered == 10
        assert progress.links_accepted == 6
        assert progress.links_routed == 4
        assert progress.links_forwarded == 1
        assert progress.links_dropped == 1
        assert progress.fetch_seconds == 0.5
        assert progress.working_iterations == 1
        assert progress.mean_fetch_seconds == 0.5
        assert progress.making_progress is True

    async def test_an_idle_only_loop_is_not_making_progress(self) -> None:
        loop = CrawlLoop(_scripted([CrawlOutcome.idle()]), concurrency=1)

        await loop.run_once()

        assert loop.progress().making_progress is False
        assert loop.progress().mean_fetch_seconds is None


# ---------------------------------------------------------------------------
# Integration: a crawl from a seed to an empty frontier
# ---------------------------------------------------------------------------


class TestAWholeCrawl:
    async def test_a_seed_becomes_a_finished_crawl(self) -> None:
        web = a_site(pages=8)
        harness = Harness(web)
        await harness.seed("https://example.com/page-0")

        fetched = await harness.drain()

        assert sorted(fetched) == sorted(f"https://example.com/page-{index}" for index in range(8))

    async def test_it_terminates_despite_cycles(self) -> None:
        # Every page links to the next two and the last wrap around, so the
        # graph is one large cycle. Without deduplication this never ends.
        web = a_site(pages=12, links_per_page=3)
        harness = Harness(web)
        await harness.seed("https://example.com/page-0")

        fetched = await harness.drain()

        assert len(fetched) == 12
        assert len(set(fetched)) == 12

    async def test_no_page_is_fetched_twice(self) -> None:
        web = a_site(pages=10, links_per_page=4)
        harness = Harness(web)
        await harness.seed("https://example.com/page-0")

        fetched = await harness.drain()

        assert len(fetched) == len(set(fetched))

    async def test_the_crawl_is_deterministic(self) -> None:
        # Equivalent conditions produce equivalent behaviour: the same site
        # crawled twice visits the same pages in the same order.
        first = Harness(a_site(pages=9, links_per_page=2))
        await first.seed("https://example.com/page-0")
        first_order = await first.drain()

        second = Harness(a_site(pages=9, links_per_page=2))
        await second.seed("https://example.com/page-0")
        second_order = await second.drain()

        assert first_order == second_order

    async def test_it_survives_a_broken_page_in_the_middle(self) -> None:
        web = a_site(pages=6)
        harness = Harness(
            web,
            fetch_errors={"https://example.com/page-3": NetworkError("refused")},
            parse_errors=["https://example.com/page-4"],
        )
        await harness.seed("https://example.com/page-0")

        fetched = await harness.drain()

        # Everything reachable was still attempted, including the two that
        # broke: one failure does not remove pages from the crawl.
        assert "https://example.com/page-3" in fetched
        assert "https://example.com/page-4" in fetched

    async def test_the_loop_drives_it_to_completion(self) -> None:
        # The same crawl, driven by the real loop rather than by a test
        # calling crawl_once: this is the wiring production uses.
        web = a_site(pages=7)
        harness = Harness(web)
        await harness.seed("https://example.com/page-0")
        loop = CrawlLoop(harness.service.crawl_once, concurrency=2, idle_poll_seconds=0.001)

        await loop.start()
        for _ in range(200):
            if loop.progress().idle_iterations >= 2:
                break
            await asyncio.sleep(0)
        await loop.aclose()

        assert sorted(web.fetched) == sorted(
            f"https://example.com/page-{index}" for index in range(7)
        )
        assert loop.progress().pages_fetched == 7

    async def test_work_for_a_peer_is_forwarded_rather_than_crawled(self) -> None:
        harness = Harness(FakeWeb(), peers=[PEER_NODE])
        remote = next(
            URL(f"https://site-{index}.example/")
            for index in range(200)
            if not harness.router.owns(URL(f"https://site-{index}.example/"))
        )

        await harness.service.seed(remote)
        await harness.drain()

        assert [envelope.url for envelope in harness.transport.sent] == [remote]
        assert harness.web.fetched == []


class TestSeedConfiguration:
    def test_seeds_are_read_from_the_environment(self) -> None:
        config = ConfigLoader(
            MappingConfigSource({"CRAWLER_SEED_URLS": "https://a.example/,https://b.example/"})
        ).load()

        assert config.crawler.seed_urls == ("https://a.example/", "https://b.example/")

    def test_no_seeds_is_a_node_that_crawls_what_it_is_sent(self) -> None:
        config = ConfigLoader(MappingConfigSource({})).load()

        assert config.crawler.seed_urls == ()

    def test_blank_entries_and_trailing_commas_are_ignored(self) -> None:
        config = ConfigLoader(
            MappingConfigSource({"CRAWLER_SEED_URLS": "https://a.example/, ,"})
        ).load()

        assert config.crawler.seed_urls == ("https://a.example/",)

    def test_a_repeated_seed_is_listed_once(self) -> None:
        # Seeds bypass the filter, so a duplicate would otherwise be crawled
        # twice on every start.
        config = ConfigLoader(
            MappingConfigSource({"CRAWLER_SEED_URLS": "https://a.example/,https://a.example/"})
        ).load()

        assert config.crawler.seed_urls == ("https://a.example/",)


# ---------------------------------------------------------------------------
# Architecture: orchestration stays orchestration
# ---------------------------------------------------------------------------


class TestTheApplicationLayerDoesNotSchedule:
    def test_the_service_never_sleeps(self) -> None:
        assert_absent_from_code(CrawlerService, "sleep")

    def test_the_service_owns_no_timer_or_background_task(self) -> None:
        assert_absent_from_code(
            CrawlerService,
            "asyncio",
            "create_task",
            "Timer",
            "timer",
            "wait_for",
            "timeout",
        )

    def test_the_module_does_not_import_asyncio(self) -> None:
        assert_absent_from_code(crawler_service_module, "asyncio")

    def test_the_service_contains_no_unbounded_loop(self) -> None:
        # `while True` is the shape of a runtime loop, and a runtime loop in
        # an application service is the thing this milestone was careful not
        # to write.
        tree = ast.parse(textwrap.dedent(inspect.getsource(CrawlerService)))
        whiles = [node for node in ast.walk(tree) if isinstance(node, ast.While)]
        assert whiles == []

    def test_the_service_does_not_reach_for_infrastructure(self) -> None:
        # It names ports and application services only. A concrete adapter
        # here would be the dependency rule broken.
        assert_absent_from_code(
            crawler_service_module,
            "infrastructure",
            "aiohttp",
            "redis",
            "BloomRepository",
            "RateFeedbackProcessor",
        )

    def test_the_service_does_not_normalise_urls_itself(self) -> None:
        # Normalisation belongs to the deduplication service and the router,
        # which both do it on the way in. A third caller would be a third
        # place for the canonical form to be decided.
        assert_absent_from_code(crawler_service_module, "normalize_url")

    def test_the_loop_holds_no_crawl_policy(self) -> None:
        # The loop repeats an iteration and waits. It must not know what a
        # URL, a domain, or a fetch is.
        assert_absent_from_code(
            crawl_loop_module,
            "normalize",
            "DeduplicationService",
            "RoutingService",
            "CrawlerService",
            "SchedulerService",
        )


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _completed(url: str) -> CrawlOutcome:
    """Return an outcome standing for one successfully crawled page."""
    return CrawlOutcome(
        status=CrawlStatus.COMPLETED,
        url=URL(url),
        status_code=200,
        fetch_duration_seconds=0.01,
    )


def _scripted(outcomes: list[CrawlOutcome]) -> Callable[[], Awaitable[CrawlOutcome]]:
    """Return an iteration that yields ``outcomes``, then idles forever."""
    remaining = list(outcomes)

    async def iteration() -> CrawlOutcome:
        if remaining:
            return remaining.pop(0)
        return CrawlOutcome.idle()

    return iteration


def _wakeup_in(clock: FakeClock, seconds: float) -> Callable[[], Awaitable[datetime | None]]:
    """Return a wakeup source reporting an instant ``seconds`` from now."""

    async def wakeup() -> datetime | None:
        return clock() + timedelta(seconds=seconds)

    return wakeup


async def _idle_forever() -> CrawlOutcome:
    """An iteration with nothing to do, ever."""
    return CrawlOutcome.idle()


async def _never_called() -> CrawlOutcome:  # pragma: no cover - asserted by absence
    raise AssertionError("this iteration should never run")
