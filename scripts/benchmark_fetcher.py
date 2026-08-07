"""Benchmark the HTTP fetching layer.

Measures single-fetch latency, 100 concurrent fetches, 1000 sequential
fetches, and what connection pooling is worth. Runs against a local server
started by the script itself, so the numbers reflect client and pool
overhead rather than anyone's network.

Dependency-free: ``time.perf_counter`` and the project's own structured
logging, no benchmark framework.

Run with::

    uv run python scripts/benchmark_fetcher.py
"""

import asyncio
import statistics
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Final

from aiohttp import web

from crawler.core.config import CrawlerConfig, HttpConfig, LogFormat, LoggingConfig
from crawler.core.logging import configure_logging, get_logger
from crawler.core.value_objects import URL
from crawler.infrastructure.http import AiohttpFetcher, HttpSessionProvider

SEQUENTIAL: Final = 1_000
CONCURRENT: Final = 100
BODY: Final = b"<html><body>" + b"x" * 4_000 + b"</body></html>"

_logger = get_logger("benchmark.fetcher")


async def _serve(request: web.Request) -> web.Response:
    return web.Response(body=BODY, content_type="text/html")


@asynccontextmanager
async def local_server() -> AsyncIterator[str]:
    """Start a local HTTP server and yield its base URL."""
    app = web.Application()
    app.router.add_get("/page", _serve)
    runner = web.AppRunner(app, access_log=None, shutdown_timeout=0.1)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    try:
        yield f"http://127.0.0.1:{runner.addresses[0][1]}"
    finally:
        await runner.cleanup()


def a_config(*, max_connections_per_host: int = 32) -> HttpConfig:
    """Return HTTP settings for the benchmark.

    The benchmark serves from a loopback server, which the address guard is
    there to refuse, so it opts out.
    """
    return HttpConfig(
        connect_timeout_seconds=5.0,
        read_timeout_seconds=10.0,
        total_timeout_seconds=15.0,
        max_redirects=5,
        max_connections=200,
        max_connections_per_host=max_connections_per_host,
        max_response_bytes=10 * 1024 * 1024,
        accept="text/html",
        accept_language="en",
        allow_private_addresses=True,
    )


def crawler_settings() -> CrawlerConfig:
    """Return crawler identity settings for the benchmark."""
    return CrawlerConfig(
        node_id="node-bench",
        max_depth=3,
        max_concurrent_fetches=CONCURRENT,
        user_agent="DistributedCrawler/1.0",
        request_timeout_seconds=15.0,
    )


def report(name: str, samples: list[float], extra: str = "") -> None:
    """Log the latency spread and throughput for one phase."""
    ordered = sorted(samples)
    total = sum(samples)
    _logger.info(
        "%-32s n=%5d  mean=%7.2f ms  p50=%7.2f ms  p95=%7.2f ms  rate=%8.0f req/s%s",
        name,
        len(samples),
        statistics.fmean(samples) * 1000,
        ordered[len(ordered) // 2] * 1000,
        ordered[int(len(ordered) * 0.95)] * 1000,
        len(samples) / total if total else 0.0,
        extra,
    )


async def timed_fetch(fetcher: AiohttpFetcher, url: URL) -> float:
    """Fetch ``url`` and return how long it took in seconds."""
    start = time.perf_counter()
    await fetcher.fetch_url(url)
    return time.perf_counter() - start


async def measure_single(fetcher: AiohttpFetcher, url: URL) -> None:
    """Report the latency of one fetch on a cold pool, then a warm one."""
    cold = await timed_fetch(fetcher, url)
    warm = await timed_fetch(fetcher, url)
    _logger.info(
        "%-32s cold=%7.2f ms  warm=%7.2f ms  (saved %5.2f ms by reusing the connection)",
        "single fetch",
        cold * 1000,
        warm * 1000,
        (cold - warm) * 1000,
    )


async def measure_sequential(fetcher: AiohttpFetcher, url: URL) -> None:
    """Report latency across many back-to-back fetches."""
    samples = [await timed_fetch(fetcher, url) for _ in range(SEQUENTIAL)]
    report(f"{SEQUENTIAL} sequential", samples)


async def measure_concurrent(fetcher: AiohttpFetcher, url: URL) -> None:
    """Report latency and wall time for many fetches in flight at once."""
    start = time.perf_counter()
    samples = await asyncio.gather(*(timed_fetch(fetcher, url) for _ in range(CONCURRENT)))
    wall = time.perf_counter() - start
    report(
        f"{CONCURRENT} concurrent",
        list(samples),
        f"  wall={wall * 1000:.1f} ms  effective={CONCURRENT / wall:.0f} req/s",
    )


async def measure_pooling(base: str) -> None:
    """Compare a reused pool against one connection per request.

    A pool limited to a single connection per host still reuses it; forcing a
    fresh connection each time means a TCP handshake per request, which is
    what pooling exists to avoid.
    """
    url = URL(f"{base}/page")
    requests = 200

    async with HttpSessionProvider.from_config(a_config(), crawler_settings()) as pooled:
        fetcher = AiohttpFetcher(pooled, a_config())
        await fetcher.fetch_url(url)  # Warm the pool.
        start = time.perf_counter()
        for _ in range(requests):
            await fetcher.fetch_url(url)
        with_pool = time.perf_counter() - start

    start = time.perf_counter()
    for _ in range(requests):
        # A fresh session per request, so nothing can be reused.
        async with HttpSessionProvider.from_config(a_config(), crawler_settings()) as fresh:
            await AiohttpFetcher(fresh, a_config()).fetch_url(url)
    without_pool = time.perf_counter() - start

    _logger.info(
        "%-32s n=%5d  pooled=%7.1f ms  fresh-connection=%7.1f ms  speedup=%4.1fx",
        "connection reuse",
        requests,
        with_pool * 1000,
        without_pool * 1000,
        without_pool / with_pool if with_pool else 0.0,
    )


async def main() -> None:
    """Run every fetcher benchmark against a local server."""
    configure_logging(LoggingConfig(level="INFO", format=LogFormat.TEXT))
    async with local_server() as base:
        _logger.info("fetcher benchmark against %s, body=%d bytes", base, len(BODY))
        url = URL(f"{base}/page")
        async with HttpSessionProvider.from_config(a_config(), crawler_settings()) as provider:
            fetcher = AiohttpFetcher(provider, a_config())
            await measure_single(fetcher, url)
            await measure_sequential(fetcher, url)
            await measure_concurrent(fetcher, url)
        await measure_pooling(base)


if __name__ == "__main__":
    asyncio.run(main())
