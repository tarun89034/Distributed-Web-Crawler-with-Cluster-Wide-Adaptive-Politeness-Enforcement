"""Benchmark the local frontier.

Measures enqueue throughput, dequeue throughput, and the cost of priority
scheduling under mixed load. Dependency-free: ``time.perf_counter`` and the
project's own structured logging, no benchmark framework.

Run with::

    uv run python scripts/benchmark_frontier.py
"""

import asyncio
import statistics
import time
from datetime import UTC, datetime
from typing import Final

from crawler.core.config import FrontierConfig, LogFormat, LoggingConfig
from crawler.core.domain import CrawlPriority
from crawler.core.logging import configure_logging, get_logger
from crawler.core.models import QueueEntry
from crawler.core.value_objects import URL
from crawler.infrastructure.scheduling import LocalFrontier

ENTRIES: Final = 100_000
AGING_INTERVAL: Final = 64

_logger = get_logger("benchmark.frontier")


def build_entries(count: int, *, mixed: bool) -> list[QueueEntry]:
    """Return ``count`` entries, either all NORMAL or cycling every priority."""
    now = datetime.now(UTC)
    priorities = list(CrawlPriority)
    return [
        QueueEntry(
            url=URL(f"https://site{index % 4096:04d}.example/p/{index}"),
            depth=index % 8,
            discovered_at=now,
            priority=priorities[index % len(priorities)] if mixed else CrawlPriority.NORMAL,
            parent=None,
        )
        for index in range(count)
    ]


def new_frontier(capacity: int) -> LocalFrontier:
    """Return an empty frontier sized to hold ``capacity`` entries."""
    return LocalFrontier(FrontierConfig(max_size=capacity, aging_interval_cycles=AGING_INTERVAL))


def report(name: str, seconds: float, operations: int) -> None:
    """Log throughput and per-operation cost for one phase."""
    _logger.info(
        "%-28s n=%7d  total=%7.1f ms  per_op=%6.2f us  rate=%10.0f ops/s",
        name,
        operations,
        seconds * 1000,
        seconds / operations * 1_000_000,
        operations / seconds,
    )


async def measure_enqueue(entries: list[QueueEntry]) -> LocalFrontier:
    """Fill a frontier and report enqueue throughput."""
    frontier = new_frontier(len(entries))
    start = time.perf_counter()
    for entry in entries:
        await frontier.enqueue(entry)
    report("enqueue", time.perf_counter() - start, len(entries))
    return frontier


async def measure_dequeue(frontier: LocalFrontier, label: str, operations: int) -> None:
    """Drain a frontier and report dequeue throughput."""
    start = time.perf_counter()
    drained = 0
    while await frontier.dequeue() is not None:
        drained += 1
    report(label, time.perf_counter() - start, drained or operations)


async def measure_interleaved(entries: list[QueueEntry]) -> None:
    """Report steady-state cost when enqueue and dequeue alternate."""
    frontier = new_frontier(len(entries))
    start = time.perf_counter()
    for entry in entries:
        await frontier.enqueue(entry)
        await frontier.dequeue()
    report("interleaved enqueue+dequeue", time.perf_counter() - start, len(entries) * 2)


async def measure_snapshot(entries: list[QueueEntry], samples: int = 1_000) -> None:
    """Report the cost of taking a metrics snapshot on a full frontier."""
    frontier = new_frontier(len(entries))
    for entry in entries:
        await frontier.enqueue(entry)
    timings: list[float] = []
    for _ in range(samples):
        start = time.perf_counter()
        await frontier.snapshot()
        timings.append(time.perf_counter() - start)
    _logger.info(
        "%-28s n=%7d  mean=%6.2f us  p95=%6.2f us  (depth=%d)",
        "snapshot",
        samples,
        statistics.fmean(timings) * 1_000_000,
        sorted(timings)[int(samples * 0.95)] * 1_000_000,
        len(entries),
    )


async def main() -> None:
    """Run every frontier benchmark."""
    configure_logging(LoggingConfig(level="INFO", format=LogFormat.TEXT))
    _logger.info(
        "local frontier benchmark: %d entries, aging interval %d cycles",
        ENTRIES,
        AGING_INTERVAL,
    )

    _logger.info("-- single priority (NORMAL only) --")
    uniform = build_entries(ENTRIES, mixed=False)
    frontier = await measure_enqueue(uniform)
    await measure_dequeue(frontier, "dequeue", ENTRIES)

    _logger.info("-- mixed priorities (HIGH/NORMAL/LOW) --")
    mixed = build_entries(ENTRIES, mixed=True)
    frontier = await measure_enqueue(mixed)
    await measure_dequeue(frontier, "dequeue (priority scheduling)", ENTRIES)

    _logger.info("-- steady state and metrics --")
    await measure_interleaved(mixed)
    await measure_snapshot(mixed)


if __name__ == "__main__":
    asyncio.run(main())
