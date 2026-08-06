"""Benchmark crawl loop orchestration.

The loop adds no I/O of its own — it dispatches, fetches, parses, filters, and
routes, and every one of those was measured in an earlier milestone. So the
question here is not "how fast is a fetch" but **what does orchestration cost
on top of the work it orchestrates**, and whether that overhead stays flat as
the crawl grows.

Four things are measured:

- **Iteration overhead** — one full ``crawl_once`` against an instant fetcher
  and parser. Everything the loop does per page except the network: dispatch,
  context construction, rate observation, deduplication, routing. This is the
  figure that decides whether a node's throughput is bounded by the crawler or
  by the sites it crawls.
- **Scaling in page size** — the same iteration over documents carrying 10,
  50, and 200 links, since per-link work (filter, route, queue) is where the
  cost actually lives.
- **Whole-crawl throughput** — a connected site crawled from one seed until
  the frontier drains, reported in pages and links per second.
- **Concurrency** — the same crawl run by the real :class:`CrawlLoop` at
  1, 4, and 16 workers. With no I/O to overlap, more workers cannot help;
  what this shows is that they do not *hurt*, which is the property that
  matters for a pool sized against a network that is not here.

Dependency-free: ``time.perf_counter`` and the project's own structured
logging, no benchmark framework, no Redis, no sockets. The fetcher and parser
are the same in-process models the tests use, so what is measured is the
orchestration and nothing else.

Run with::

    uv run python scripts/benchmark_crawl_loop.py
"""

import asyncio
import logging
import statistics
import time
from datetime import UTC, datetime
from typing import Final

from crawler.application.services import (
    CrawlerService,
    DeduplicationService,
    RoutingService,
    SchedulerService,
)
from crawler.core.config import (
    CrawlerConfig,
    FrontierConfig,
    LogFormat,
    LoggingConfig,
    RateLimiterConfig,
)
from crawler.core.logging import configure_logging, get_logger
from crawler.core.models import BloomSnapshot, FetchContext, FetchResult, ParseResult
from crawler.core.value_objects import URL, NodeID, URLFingerprint
from crawler.infrastructure.hashing import (
    ConsistentHashRing,
    HashRingOwnershipResolver,
    Sha256UrlFingerprinter,
)
from crawler.infrastructure.scheduling import (
    CrawlLoop,
    LocalFrontier,
    PolitenessController,
    RateFeedbackProcessor,
)

#: Pages in the sites crawled end to end.
SITE_SIZES: Final = (200, 2_000)

#: Links per document, for the scaling sweep.
LINK_COUNTS: Final = (10, 50, 200)

#: Worker counts for the concurrency sweep.
WORKER_COUNTS: Final = (1, 4, 16)

#: Iterations measured when timing one turn of the loop.
ITERATION_SAMPLES: Final = 2_000

NOW: Final = datetime(2026, 8, 6, 12, 0, 0, tzinfo=UTC)
NODE: Final = NodeID("node-bench")
HOST: Final = "bench.example"

_logger = get_logger("benchmark.crawl_loop")


def a_clock() -> datetime:
    """Return a fixed instant; the benchmark measures work, not wall time."""
    return NOW


class InstantBloomRepository:
    """An exact seen-URL set with no I/O, so the crawl measures only the crawl."""

    __slots__ = ("_fingerprinter", "seen")

    def __init__(self) -> None:
        self.seen: set[str] = set()
        self._fingerprinter = Sha256UrlFingerprinter()

    async def check_and_add(self, url: URL) -> bool:
        """Record ``url`` and report whether it was already known."""
        key = url.value
        already_seen = key in self.seen
        self.seen.add(key)
        return already_seen

    async def snapshot(self) -> BloomSnapshot:
        """Return a placeholder view; occupancy is not what this measures."""
        return BloomSnapshot(
            estimated_insertions=len(self.seen),
            bit_array_size=1,
            hash_functions=1,
            fill_ratio=0.0,
            estimated_false_positive_rate=0.0,
        )

    def fingerprint(self, url: URL) -> URLFingerprint:
        """Return the production fingerprint for ``url``."""
        return self._fingerprinter.fingerprint(url)


class InstantFetcher:
    """Returns a prepared response without touching a socket."""

    __slots__ = ("_body", "pages")

    def __init__(self, body: bytes = b"<html></html>") -> None:
        self._body = body
        self.pages = 0

    async def fetch(self, context: FetchContext) -> FetchResult:
        """Return a prepared 200 for whatever was asked for."""
        self.pages += 1
        return FetchResult(
            requested_url=context.url,
            final_url=context.url,
            status_code=200,
            headers={"content-type": "text/html"},
            body=self._body,
            content_type="text/html",
            content_length=len(self._body),
            elapsed_seconds=0.0,
            fetched_at=NOW,
        )


class SiteParser:
    """Returns the links a site map declares for the page being parsed."""

    __slots__ = ("_links",)

    def __init__(self, links: dict[str, tuple[URL, ...]]) -> None:
        self._links = links

    def parse(self, page: FetchResult) -> ParseResult:
        """Return the links the site map declares for this page."""
        return ParseResult(
            source_url=page.final_url,
            discovered_urls=self._links.get(page.final_url.value, ()),
            encoding="utf-8",
            parse_duration_seconds=0.0,
        )


def a_site(pages: int, links_per_page: int) -> dict[str, tuple[URL, ...]]:
    """Return a connected site map of ``pages`` pages, cycles included."""
    return {
        f"https://{HOST}/page-{index}": tuple(
            URL(f"https://{HOST}/page-{(index + offset) % pages}")
            for offset in range(1, links_per_page + 1)
        )
        for index in range(pages)
    }


def a_service(
    site: dict[str, tuple[URL, ...]],
    *,
    frontier_size: int = 2_000_000,
) -> tuple[CrawlerService, SchedulerService, InstantFetcher]:
    """Assemble a crawler over ``site``, wired as the composition root wires it."""
    ring = ConsistentHashRing(virtual_nodes_per_node=128)
    ring.add_node(NODE)
    resolver = HashRingOwnershipResolver(ring)

    frontier = LocalFrontier(
        FrontierConfig(max_size=frontier_size, aging_interval_cycles=100), clock=a_clock
    )
    rate_config = RateLimiterConfig(
        default_requests_per_second=1_000_000.0,
        burst_capacity=1_000_000,
        dispatch_lookahead=8,
        adaptive=False,
        minimum_requests_per_second=0.1,
        maximum_requests_per_second=10_000_000.0,
        increase_step=0.1,
        decrease_multiplier=0.5,
        successes_before_increase=5,
        latency_threshold_seconds=2.0,
    )
    politeness = PolitenessController(rate_config, clock=a_clock)
    scheduler = SchedulerService(frontier, politeness, lookahead=rate_config.dispatch_lookahead)
    router = RoutingService(resolver, scheduler, NODE, clock=a_clock)
    deduplication = DeduplicationService(
        InstantBloomRepository(), Sha256UrlFingerprinter(), clock=a_clock
    )
    fetcher = InstantFetcher()
    service = CrawlerService(
        scheduler,
        fetcher,
        SiteParser(site),
        deduplication,
        router,
        CrawlerConfig(
            node_id=NODE.value,
            max_depth=1_000_000,
            max_concurrent_fetches=1,
            user_agent="Benchmark/1.0",
            request_timeout_seconds=30.0,
        ),
        rate_feedback=RateFeedbackProcessor(politeness, clock=a_clock),
        clock=a_clock,
    )
    return service, scheduler, fetcher


async def measure_iteration_overhead(links_per_page: int) -> None:
    """Time one full iteration against instant I/O."""
    site = a_site(ITERATION_SAMPLES * 2, links_per_page)
    service, _, _ = a_service(site)
    await service.seed(URL(f"https://{HOST}/page-0"))

    durations: list[float] = []
    for _ in range(ITERATION_SAMPLES):
        started = time.perf_counter()
        outcome = await service.crawl_once()
        durations.append(time.perf_counter() - started)
        if outcome.is_idle:
            break

    mean = statistics.mean(durations)
    _logger.info(
        "iteration overhead",
        extra={
            "links_per_page": links_per_page,
            "iterations": len(durations),
            "mean_us": round(mean * 1_000_000, 2),
            "median_us": round(statistics.median(durations) * 1_000_000, 2),
            "per_link_us": round(mean * 1_000_000 / max(links_per_page, 1), 3),
            "iterations_per_second": round(1 / mean),
        },
    )


async def measure_whole_crawl(pages: int, links_per_page: int = 10) -> None:
    """Crawl a whole site from one seed and report throughput."""
    site = a_site(pages, links_per_page)
    service, _, fetcher = a_service(site)
    await service.seed(URL(f"https://{HOST}/page-0"))

    discovered = 0
    started = time.perf_counter()
    while True:
        outcome = await service.crawl_once()
        if outcome.is_idle:
            break
        discovered += outcome.discovered_links
    elapsed = time.perf_counter() - started

    _logger.info(
        "whole crawl",
        extra={
            "pages": pages,
            "links_per_page": links_per_page,
            "pages_crawled": fetcher.pages,
            "links_seen": discovered,
            "elapsed_ms": round(elapsed * 1000, 2),
            "pages_per_second": round(fetcher.pages / elapsed),
            "links_per_second": round(discovered / elapsed),
            "us_per_page": round(elapsed * 1_000_000 / fetcher.pages, 2),
        },
    )


async def measure_concurrency(workers: int, pages: int = 2_000) -> None:
    """Run the same crawl through the real loop at ``workers`` workers.

    With no I/O to overlap, extra workers cannot increase throughput. What
    this shows is the cost of *having* them — the pool, the idle waits, the
    contention on one frontier — which is what a production pool sized for a
    network pays even when the network is fast.
    """
    site = a_site(pages, 10)
    service, _, fetcher = a_service(site)
    await service.seed(URL(f"https://{HOST}/page-0"))
    loop = CrawlLoop(service.crawl_once, concurrency=workers, idle_poll_seconds=0.001)

    started = time.perf_counter()
    await loop.start()
    while loop.progress().idle_iterations < workers:
        await asyncio.sleep(0)
    await loop.aclose()
    elapsed = time.perf_counter() - started

    progress = loop.progress()
    _logger.info(
        "concurrency",
        extra={
            "workers": workers,
            "pages_crawled": progress.pages_fetched,
            "iterations": progress.iterations,
            "idle_iterations": progress.idle_iterations,
            "elapsed_ms": round(elapsed * 1000, 2),
            "pages_per_second": round(fetcher.pages / elapsed),
        },
    )


async def main() -> None:
    """Run every phase and report."""
    # The crawler's own loggers are quietened: a crawl of 2,000 pages emits a
    # line per fetch, and measuring that would be measuring the logging.
    #
    # JSON rather than text, because every measurement here is carried in
    # ``extra=`` and the text formatter renders only the message — the
    # numbers would be computed and then thrown away.
    configure_logging(LoggingConfig(level="WARNING", format=LogFormat.JSON))
    _logger.setLevel(logging.INFO)
    _logger.info("crawl loop orchestration benchmark")

    _logger.info("-- iteration overhead (everything but the network) --")
    for links in LINK_COUNTS:
        await measure_iteration_overhead(links)

    _logger.info("-- whole crawl, seed to empty frontier --")
    for pages in SITE_SIZES:
        await measure_whole_crawl(pages)

    _logger.info("-- concurrency (no I/O to overlap; cost, not speed-up) --")
    for workers in WORKER_COUNTS:
        await measure_concurrency(workers)


if __name__ == "__main__":
    asyncio.run(main())
