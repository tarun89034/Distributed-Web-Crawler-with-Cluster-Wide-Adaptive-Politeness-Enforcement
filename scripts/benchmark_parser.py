"""Benchmark the HTML parsing layer.

Measures parse latency and link-extraction throughput over 100 and 1000
pages. Dependency-free: ``time.perf_counter`` and the project's own
structured logging, no benchmark framework.

Run with::

    uv run python scripts/benchmark_parser.py
"""

import statistics
import time
from datetime import UTC, datetime
from typing import Final

from crawler.core.config import LogFormat, LoggingConfig
from crawler.core.logging import configure_logging, get_logger
from crawler.core.models import FetchResult
from crawler.core.value_objects import URL
from crawler.infrastructure.http import BeautifulSoupParser

PAGE_COUNTS: Final = (100, 1_000)
LINKS_PER_PAGE: Final = 50
NOW: Final = datetime(2026, 8, 4, 12, 0, 0, tzinfo=UTC)

_logger = get_logger("benchmark.parser")


def build_page(index: int, link_count: int) -> FetchResult:
    """Return a realistic page carrying ``link_count`` links."""
    links = "".join(
        f'<li><a href="/section/{index}/item-{n}">Item {n}</a></li>' for n in range(link_count)
    )
    html = (
        "<!DOCTYPE html><html><head>"
        f"<title>Page {index}</title>"
        '<meta charset="utf-8">'
        '<meta name="robots" content="index, follow">'
        f'<link rel="canonical" href="https://example.com/page/{index}">'
        "</head><body><nav>"
        '<a href="/">Home</a><a href="https://other.example/x">External</a>'
        '<a href="#skip">Skip</a><a href="mailto:a@example.com">Mail</a>'
        f"</nav><ul>{links}</ul>"
        "<p>" + ("body text " * 200) + "</p>"
        "</body></html>"
    )
    body = html.encode()
    url = URL(f"https://example.com/page/{index}")
    return FetchResult(
        requested_url=url,
        final_url=url,
        status_code=200,
        headers={"Content-Type": "text/html; charset=utf-8"},
        body=body,
        content_type="text/html; charset=utf-8",
        content_length=len(body),
        elapsed_seconds=0.01,
        fetched_at=NOW,
    )


def measure(parser: BeautifulSoupParser, page_count: int) -> None:
    """Parse ``page_count`` pages and log latency and throughput."""
    pages = [build_page(index, LINKS_PER_PAGE) for index in range(page_count)]
    total_bytes = sum(page.content_length for page in pages)

    samples: list[float] = []
    links = 0
    start = time.perf_counter()
    for page in pages:
        began = time.perf_counter()
        result = parser.parse(page)
        samples.append(time.perf_counter() - began)
        links += result.link_count
    wall = time.perf_counter() - start

    ordered = sorted(samples)
    _logger.info(
        "%-14s n=%5d  mean=%7.2f ms  p50=%7.2f ms  p95=%7.2f ms  "
        "%6.0f pages/s  %8.0f links/s  %5.1f MB/s",
        f"{page_count} pages",
        page_count,
        statistics.fmean(samples) * 1000,
        ordered[len(ordered) // 2] * 1000,
        ordered[int(len(ordered) * 0.95)] * 1000,
        page_count / wall,
        links / wall,
        total_bytes / wall / 1_048_576,
    )


def main() -> None:
    """Run the parser benchmark at every configured page count."""
    configure_logging(LoggingConfig(level="INFO", format=LogFormat.TEXT))
    parser = BeautifulSoupParser()
    _logger.info(
        "parser benchmark: backend=%s, %d links per page",
        parser.backend,
        LINKS_PER_PAGE,
    )
    for page_count in PAGE_COUNTS:
        measure(parser, page_count)


if __name__ == "__main__":
    main()
