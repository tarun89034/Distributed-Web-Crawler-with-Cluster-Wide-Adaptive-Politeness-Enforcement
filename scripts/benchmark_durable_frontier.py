"""Benchmark what durability costs the frontier.

The frontier's in-memory operations were measured at milestone 4: enqueue
2.7 µs, dequeue 1.7 µs, snapshot 8 µs at full depth. Durability adds a
journal write to each *mutation* and nothing at all to the reads. So the only
question worth asking here is **what the journal adds**, and whether it adds
it to the operations that run on the hot path.

Four things are measured:

- **Enqueue and dequeue**, in memory and journalled, side by side. The ratio
  is the honest cost of durability, and it is paid per URL.
- **Both synchronous levels.** ``normal`` buffers the commit; ``full``
  fsyncs it. The gap between them is the price of surviving a power cut
  rather than merely a crash, and it is the one setting an operator actually
  has to think about.
- **The read path**, to show it is untouched. `peek_candidates` is what runs
  on every dispatch, and if durability had put a database call there the
  design would be wrong.
- **Recovery**, at 1,000 and 100,000 queued URLs — the figure that decides
  whether a large frontier is recoverable in a startup window or only in
  principle.

Dependency-free and offline: ``time.perf_counter``, a temporary directory,
and the project's own logging. No Redis, no sockets, no network.

Run with::

    uv run python scripts/benchmark_durable_frontier.py
"""

import asyncio
import logging
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Final

from crawler.core.config import FrontierConfig, LogFormat, LoggingConfig
from crawler.core.logging import configure_logging, get_logger
from crawler.core.models import QueueEntry
from crawler.core.value_objects import URL
from crawler.infrastructure.persistence import SqliteFrontierStore
from crawler.infrastructure.scheduling import DurableFrontier, LocalFrontier

#: URLs pushed through each timed operation.
OPERATION_SAMPLES: Final = 20_000

#: Queue depths recovery is measured at.
RECOVERY_DEPTHS: Final = (1_000, 100_000)

#: Durability levels compared.
SYNCHRONOUS_LEVELS: Final = ("normal", "full")

#: `full` fsyncs per commit, so a full-sized run of it would dominate the
#: whole benchmark. It gets a smaller sample and the rate is reported per
#: operation, which is comparable either way.
FSYNC_SAMPLES: Final = 2_000

NOW: Final = datetime(2026, 8, 6, 12, 0, 0, tzinfo=UTC)

_logger = get_logger("benchmark.durable_frontier")


def a_clock() -> datetime:
    """Return a fixed instant; the benchmark measures work, not wall time."""
    return NOW


def a_config(max_size: int = 500_000) -> FrontierConfig:
    """Return frontier settings large enough not to be the bottleneck."""
    return FrontierConfig(max_size=max_size, aging_interval_cycles=100)


def entries(count: int) -> list[QueueEntry]:
    """Return ``count`` distinct queued work items."""
    return [
        QueueEntry(
            url=URL(f"https://site{index % 997}.example/path/{index}"),
            depth=index % 6,
            discovered_at=NOW,
        )
        for index in range(count)
    ]


async def measure_in_memory(work: list[QueueEntry]) -> tuple[float, float]:
    """Return mean enqueue and dequeue cost with no journal, in seconds."""
    frontier = LocalFrontier(a_config(), clock=a_clock)

    started = time.perf_counter()
    for entry in work:
        await frontier.enqueue(entry)
    enqueue = (time.perf_counter() - started) / len(work)

    started = time.perf_counter()
    for _ in work:
        await frontier.dequeue()
    dequeue = (time.perf_counter() - started) / len(work)
    return enqueue, dequeue


async def measure_journalled(
    work: list[QueueEntry], *, synchronous: str, directory: Path
) -> tuple[float, float, int]:
    """Return mean enqueue and dequeue cost with a journal, and its size."""
    path = directory / f"bench-{synchronous}.db"
    store = SqliteFrontierStore(path, synchronous=synchronous, in_flight_retention=256)
    frontier = DurableFrontier(LocalFrontier(a_config(), clock=a_clock), store)

    started = time.perf_counter()
    for entry in work:
        await frontier.enqueue(entry)
    enqueue = (time.perf_counter() - started) / len(work)

    started = time.perf_counter()
    for _ in work:
        await frontier.dequeue()
    dequeue = (time.perf_counter() - started) / len(work)

    size = store.storage_bytes()
    await frontier.aclose()
    path.unlink(missing_ok=True)
    return enqueue, dequeue, size


async def measure_read_path(work: list[QueueEntry], directory: Path) -> None:
    """Compare the dispatch read path with and without a journal.

    The point being made is that these two numbers are the same. If they are
    not, durability has reached the hot path and the design is wrong.
    """
    memory = LocalFrontier(a_config(), clock=a_clock)
    path = directory / "bench-read.db"
    durable = DurableFrontier(
        LocalFrontier(a_config(), clock=a_clock),
        SqliteFrontierStore(path, in_flight_retention=256),
    )
    for entry in work:
        await memory.enqueue(entry)
        await durable.enqueue(entry)

    samples = 5_000
    started = time.perf_counter()
    for _ in range(samples):
        await memory.peek_candidates(32)
    memory_cost = (time.perf_counter() - started) / samples

    started = time.perf_counter()
    for _ in range(samples):
        await durable.peek_candidates(32)
    durable_cost = (time.perf_counter() - started) / samples

    await durable.aclose()
    path.unlink(missing_ok=True)
    _logger.info(
        "read path (peek_candidates, window of 32)",
        extra={
            "queued": len(work),
            "in_memory_us": round(memory_cost * 1_000_000, 2),
            "journalled_us": round(durable_cost * 1_000_000, 2),
            "overhead_percent": round((durable_cost / memory_cost - 1) * 100, 1),
        },
    )


async def measure_recovery(depth: int, directory: Path) -> None:
    """Journal ``depth`` URLs, reopen, and time restoring them."""
    path = directory / f"bench-recover-{depth}.db"
    store = SqliteFrontierStore(path, in_flight_retention=256)
    frontier = DurableFrontier(LocalFrontier(a_config(), clock=a_clock), store)
    for entry in entries(depth):
        await frontier.enqueue(entry)
    size = store.storage_bytes()
    await frontier.aclose()

    restarted = DurableFrontier(
        LocalFrontier(a_config(), clock=a_clock),
        SqliteFrontierStore(path, in_flight_retention=256),
    )
    started = time.perf_counter()
    result = await restarted.recover()
    elapsed = time.perf_counter() - started
    await restarted.aclose()
    path.unlink(missing_ok=True)

    _logger.info(
        "recovery",
        extra={
            "queued": depth,
            "recovered": result.total,
            "elapsed_ms": round(elapsed * 1000, 2),
            "us_per_url": round(elapsed * 1_000_000 / depth, 2),
            "journal_bytes": size,
            "bytes_per_url": round(size / depth, 1),
        },
    )


async def measure_operations(directory: Path) -> None:
    """Compare mutation cost with and without a journal, at both levels."""
    work = entries(OPERATION_SAMPLES)
    memory_enqueue, memory_dequeue = await measure_in_memory(work)
    _logger.info(
        "in memory (no journal)",
        extra={
            "samples": OPERATION_SAMPLES,
            "enqueue_us": round(memory_enqueue * 1_000_000, 2),
            "dequeue_us": round(memory_dequeue * 1_000_000, 2),
        },
    )

    for level in SYNCHRONOUS_LEVELS:
        sample = work if level == "normal" else work[:FSYNC_SAMPLES]
        enqueue, dequeue, size = await measure_journalled(
            sample, synchronous=level, directory=directory
        )
        _logger.info(
            "journalled",
            extra={
                "synchronous": level,
                "samples": len(sample),
                "enqueue_us": round(enqueue * 1_000_000, 2),
                "dequeue_us": round(dequeue * 1_000_000, 2),
                "enqueue_overhead_us": round((enqueue - memory_enqueue) * 1_000_000, 2),
                "enqueue_slowdown": round(enqueue / memory_enqueue, 1),
                "enqueues_per_second": round(1 / enqueue),
                "journal_bytes": size,
            },
        )


async def main() -> None:
    """Run every phase and report."""
    # JSON, because every measurement is carried in `extra=` and the text
    # formatter renders only the message.
    configure_logging(LoggingConfig(level="WARNING", format=LogFormat.JSON))
    _logger.setLevel(logging.INFO)
    _logger.info("durable frontier benchmark")

    with tempfile.TemporaryDirectory(prefix="crawler-bench-") as raw:
        directory = Path(raw)

        _logger.info("-- mutation cost: what the journal adds, per URL --")
        await measure_operations(directory)

        _logger.info("-- read path: what the journal must not touch --")
        await measure_read_path(entries(10_000), directory)

        _logger.info("-- recovery: restoring a queue at startup --")
        for depth in RECOVERY_DEPTHS:
            await measure_recovery(depth, directory)


if __name__ == "__main__":
    asyncio.run(main())
