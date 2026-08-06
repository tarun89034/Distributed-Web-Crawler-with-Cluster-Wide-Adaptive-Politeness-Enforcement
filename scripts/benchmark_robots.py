"""Benchmark what obeying ``robots.txt`` costs the crawl.

Milestone 16 added one ``await`` between dispatch and fetch. Everything below
exists to answer whether that was affordable, and the answer has to be given
per *dispatch* rather than per *retrieval* — a crawl of ten thousand pages on
one host retrieves one file and evaluates ten thousand URLs against it.

Four things are measured:

- **The cached evaluation**, which is the regression guard. This runs on every
  dispatch, so it is the number that matters and the number a future change is
  most likely to spoil. It is compared against a fetch to keep it in
  proportion.
- **Parsing**, by file size, from a handful of rules to a few hundred.
  Rulesets this large are rare and the cost is paid once per host per TTL.
- **Matching**, split between literal prefixes and wildcard patterns. Nearly
  every rule on the web is a literal prefix, and the implementation keeps
  those out of the regular-expression engine entirely; this says what that is
  worth.
- **The cache under pressure**, at a bound the crawl overruns, so the eviction
  path is exercised rather than assumed cheap.

Dependency-free and offline: ``time.perf_counter``, an in-memory fake fetcher,
and the project's own logging. No Redis, no sockets, no network.

Run with::

    uv run python scripts/benchmark_robots.py
"""

import asyncio
import logging
import time
from datetime import UTC, datetime
from typing import Final

from crawler.core.config import CrawlerConfig, LogFormat, LoggingConfig, RobotsConfig
from crawler.core.logging import configure_logging, get_logger
from crawler.core.models import FetchContext, FetchResult
from crawler.core.value_objects import URL
from crawler.infrastructure.http import (
    CachingRobotsPolicy,
    RobotsMatcher,
    RobotsTxtParser,
)

#: Evaluations timed per measurement.
EVALUATION_SAMPLES: Final = 50_000

#: Path matches timed per measurement.
MATCH_SAMPLES: Final = 100_000

#: Rule counts parsing is measured at.
RULE_COUNTS: Final = (10, 100, 1_000)

#: Origins pushed through a cache that cannot hold them all.
PRESSURE_ORIGINS: Final = 5_000

#: How many of those the cache is allowed to keep.
PRESSURE_BOUND: Final = 512

NOW: Final = datetime(2026, 8, 6, 12, 0, 0, tzinfo=UTC)

_logger = get_logger("benchmark.robots")


def a_clock() -> datetime:
    """Return a fixed instant; the benchmark measures work, not wall time."""
    return NOW


def a_crawler_config() -> CrawlerConfig:
    """Return crawl settings; only the user agent is read."""
    return CrawlerConfig(
        node_id="bench",
        max_depth=6,
        max_concurrent_fetches=32,
        user_agent="BenchCrawler/1.0",
        request_timeout_seconds=30.0,
        seed_urls=(),
    )


class StaticFetcher:
    """Serves one ``robots.txt`` to every origin, and counts the requests.

    Deliberately not a network. This benchmark is about the cost of *deciding*,
    and a real socket would put a millisecond of scheduling in front of a
    microsecond of work — measuring the loopback interface rather than the
    crawler.
    """

    __slots__ = ("body", "requests")

    def __init__(self, text: str) -> None:
        self.body = text.encode("utf-8")
        self.requests = 0

    async def fetch(self, context: FetchContext) -> FetchResult:
        """Return the fixed body, whatever was asked for."""
        self.requests += 1
        return FetchResult(
            requested_url=context.url,
            final_url=context.url,
            status_code=200,
            headers={"content-type": "text/plain"},
            body=self.body,
            content_type="text/plain",
            content_length=len(self.body),
            elapsed_seconds=0.0,
            fetched_at=NOW,
        )


def a_robots_file(rules: int, *, wildcards: bool = False) -> str:
    """Return a ``robots.txt`` declaring ``rules`` disallow lines."""
    lines = ["User-agent: *", "Crawl-delay: 1"]
    for index in range(rules):
        pattern = f"/section-{index}/*/private" if wildcards else f"/section-{index}/private"
        lines.append(f"Disallow: {pattern}")
    return "\n".join(lines)


def a_policy(text: str, *, cache_size: int = 4096) -> tuple[CachingRobotsPolicy, StaticFetcher]:
    """Return a policy over a fetcher serving ``text``."""
    fetcher = StaticFetcher(text)
    config = RobotsConfig(
        enabled=True,
        ttl_seconds=3600.0,
        cache_size=cache_size,
        max_bytes=512 * 1024,
        on_unreachable="deny",
    )
    return (
        CachingRobotsPolicy(fetcher, config, a_crawler_config(), clock=a_clock),
        fetcher,
    )


async def measure_cached_evaluation() -> None:
    """Time the decision that runs on every dispatch.

    **The regression guard.** If this rises materially, something has put work
    — or worse, I/O — back onto the crawl path, which is the one thing the
    design of this milestone was arranged to avoid.
    """
    for rules in RULE_COUNTS:
        policy, fetcher = a_policy(a_robots_file(rules))
        # Warm the cache, so what follows measures deciding and not retrieving.
        await policy.evaluate(URL("https://example.com/warm"))

        urls = [URL(f"https://example.com/page-{index}") for index in range(1_000)]
        started = time.perf_counter()
        for index in range(EVALUATION_SAMPLES):
            await policy.evaluate(urls[index % len(urls)])
        elapsed = (time.perf_counter() - started) / EVALUATION_SAMPLES

        snapshot = policy.snapshot()
        _logger.info(
            "cached evaluation",
            extra={
                "rules": rules,
                "samples": EVALUATION_SAMPLES,
                "per_evaluation_us": round(elapsed * 1_000_000, 3),
                "evaluations_per_second": round(1 / elapsed),
                "robots_requests": fetcher.requests,
                "cache_hit_ratio": round(snapshot.hit_ratio or 0.0, 4),
            },
        )


async def measure_single_flight() -> None:
    """Time a cold start where many workers want one host at once.

    The worst case the cache exists for: a node coming up with its whole
    concurrency pointed at one site. What is being shown is that the retrieval
    count is one, not that the timing is impressive.
    """
    policy, fetcher = a_policy(a_robots_file(100))
    urls = [URL(f"https://example.com/page-{index}") for index in range(64)]
    started = time.perf_counter()
    await asyncio.gather(*(policy.evaluate(url) for url in urls))
    elapsed = time.perf_counter() - started
    _logger.info(
        "cold start, 64 concurrent evaluations of one host",
        extra={
            "robots_requests": fetcher.requests,
            "total_ms": round(elapsed * 1000, 3),
            "per_evaluation_us": round(elapsed * 1_000_000 / len(urls), 2),
        },
    )


def measure_parsing() -> None:
    """Time turning published text into rules, by file size."""
    parser = RobotsTxtParser("BenchCrawler/1.0")
    for rules in RULE_COUNTS:
        text = a_robots_file(rules)
        samples = max(20, 20_000 // rules)
        started = time.perf_counter()
        for _ in range(samples):
            parser.parse(text, origin="https://example.com", fetched_at=NOW, expires_at=NOW)
        elapsed = (time.perf_counter() - started) / samples
        _logger.info(
            "parse robots.txt",
            extra={
                "rules": rules,
                "bytes": len(text.encode("utf-8")),
                "per_parse_us": round(elapsed * 1_000_000, 2),
                "per_rule_ns": round(elapsed * 1_000_000_000 / rules, 1),
            },
        )


def measure_matching() -> None:
    """Time matching a path, literal patterns against wildcard ones.

    Nearly every rule published on the web is a literal prefix, and those never
    reach the regular-expression engine. The gap between these two rows is what
    that specialisation is worth.
    """
    parser = RobotsTxtParser("BenchCrawler/1.0")
    for label, wildcards in (("literal prefixes", False), ("wildcard patterns", True)):
        for rules in (10, 100):
            parsed = parser.parse(
                a_robots_file(rules, wildcards=wildcards),
                origin="https://example.com",
                fetched_at=NOW,
                expires_at=NOW,
            )
            matcher = RobotsMatcher(parsed.rules)
            paths = [f"/section-{index % rules}/public/page" for index in range(1_000)]
            started = time.perf_counter()
            for index in range(MATCH_SAMPLES):
                matcher.allows(paths[index % len(paths)])
            elapsed = (time.perf_counter() - started) / MATCH_SAMPLES
            _logger.info(
                "match a path",
                extra={
                    "patterns": label,
                    "rules": rules,
                    "per_match_us": round(elapsed * 1_000_000, 3),
                    "matches_per_second": round(1 / elapsed),
                },
            )


async def measure_cache_pressure() -> None:
    """Time a crawl spanning more origins than the cache can hold.

    Every evaluation past the bound costs a retrieval and an eviction, which is
    the shape of a crawl ranging over far more hosts than it was sized for. The
    point is that the cost stays flat rather than degrading.
    """
    policy, fetcher = a_policy(a_robots_file(50), cache_size=PRESSURE_BOUND)
    urls = [URL(f"https://host-{index}.example/page") for index in range(PRESSURE_ORIGINS)]
    started = time.perf_counter()
    for url in urls:
        await policy.evaluate(url)
    elapsed = (time.perf_counter() - started) / len(urls)
    snapshot = policy.snapshot()
    _logger.info(
        "cache under pressure",
        extra={
            "origins": PRESSURE_ORIGINS,
            "cache_size": PRESSURE_BOUND,
            "per_evaluation_us": round(elapsed * 1_000_000, 2),
            "robots_requests": fetcher.requests,
            "evictions": snapshot.evictions,
            "cached_origins": snapshot.cached_origins,
        },
    )


async def main() -> None:
    """Run every measurement."""
    configure_logging(LoggingConfig(level="INFO", format=LogFormat.JSON))
    # The policy logs a line per retrieval, which would bury the measurements
    # under five thousand records in the cache-pressure run.
    logging.getLogger("crawler.infrastructure.http.robots").setLevel(logging.WARNING)

    _logger.info("robots benchmark")
    _logger.info("-- the decision that runs on every dispatch --")
    await measure_cached_evaluation()
    await measure_single_flight()
    _logger.info("-- reading a robots.txt: paid once per host per TTL --")
    measure_parsing()
    measure_matching()
    _logger.info("-- the cache, past the bound it was given --")
    await measure_cache_pressure()
    _logger.info("robots benchmark complete")


if __name__ == "__main__":
    asyncio.run(main())
