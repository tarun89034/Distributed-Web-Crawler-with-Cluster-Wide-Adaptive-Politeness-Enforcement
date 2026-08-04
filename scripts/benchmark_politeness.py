"""Benchmark the politeness engine.

Measures token consumption and dispatch-decision cost at 1,000 and 10,000
domains. Dependency-free: ``time.perf_counter`` and the project's own
structured logging, no benchmark framework.

The clock is injected and advanced explicitly, so nothing here sleeps and
the timings measure computation rather than waiting.

Run with::

    uv run python scripts/benchmark_politeness.py
"""

import statistics
import time
from datetime import UTC, datetime, timedelta
from typing import Final

from crawler.core.config import LogFormat, LoggingConfig, RateLimiterConfig
from crawler.core.logging import configure_logging, get_logger
from crawler.core.models import DispatchCandidate, QueueEntry
from crawler.core.value_objects import URL, DomainName
from crawler.infrastructure.scheduling import PolitenessController

DOMAIN_COUNTS: Final = (1_000, 10_000)
OPERATIONS: Final = 100_000
LOOKAHEAD: Final = 32
START: Final = datetime(2026, 8, 4, 12, 0, 0, tzinfo=UTC)

_logger = get_logger("benchmark.politeness")


class ManualClock:
    """A clock advanced explicitly, so timings exclude any waiting."""

    __slots__ = ("now",)

    def __init__(self) -> None:
        self.now = START

    def __call__(self) -> datetime:
        """Return the current time."""
        return self.now

    def advance(self, seconds: float) -> None:
        """Move time forward by ``seconds``."""
        self.now += timedelta(seconds=seconds)


def build_candidates(domain_count: int) -> list[DispatchCandidate]:
    """Return one candidate per domain, as a dispatch window would hold."""
    return [
        DispatchCandidate.from_entry(
            QueueEntry(
                url=URL(f"https://d{index:06d}.example/p"),
                depth=0,
                discovered_at=START,
            ),
            index + 1,
        )
        for index in range(domain_count)
    ]


def a_controller(clock: ManualClock) -> PolitenessController:
    """Return a controller generous enough that the benchmark is not gated."""
    return PolitenessController(
        RateLimiterConfig(
            default_requests_per_second=1_000_000.0,
            burst_capacity=1_000_000,
            dispatch_lookahead=LOOKAHEAD,
        ),
        clock=clock,
    )


def report(name: str, seconds: float, operations: int, extra: str = "") -> None:
    """Log throughput and per-operation cost for one phase."""
    _logger.info(
        "%-34s n=%7d  total=%8.1f ms  per_op=%6.2f us  rate=%10.0f ops/s%s",
        name,
        operations,
        seconds * 1000,
        seconds / operations * 1_000_000,
        operations / seconds,
        extra,
    )


def measure_can_dispatch(domain_count: int) -> None:
    """Time the eligibility check across a rotation of domains."""
    clock = ManualClock()
    controller = a_controller(clock)
    domains = [DomainName(f"d{index:06d}.example") for index in range(domain_count)]
    for domain in domains:
        controller.can_dispatch(domain)

    start = time.perf_counter()
    for index in range(OPERATIONS):
        controller.can_dispatch(domains[index % domain_count])
    report(f"can_dispatch ({domain_count} domains)", time.perf_counter() - start, OPERATIONS)


def measure_consume(domain_count: int) -> None:
    """Time token consumption across a rotation of domains."""
    clock = ManualClock()
    controller = a_controller(clock)
    domains = [DomainName(f"d{index:06d}.example") for index in range(domain_count)]

    start = time.perf_counter()
    for index in range(OPERATIONS):
        controller.reserve_token(domains[index % domain_count])
    report(f"token consume ({domain_count} domains)", time.perf_counter() - start, OPERATIONS)


def measure_select(domain_count: int) -> None:
    """Time the full dispatch decision over a lookahead window."""
    clock = ManualClock()
    controller = a_controller(clock)
    candidates = build_candidates(domain_count)
    decisions = OPERATIONS // 10

    start = time.perf_counter()
    for index in range(decisions):
        offset = (index * LOOKAHEAD) % max(1, domain_count - LOOKAHEAD)
        window = candidates[offset : offset + LOOKAHEAD]
        decision = controller.select(window)
        if decision.allowed:
            controller.reserve(decision.candidate)
    report(
        f"dispatch decision ({domain_count} domains)",
        time.perf_counter() - start,
        decisions,
        f"  window={LOOKAHEAD}",
    )


def measure_snapshot(domain_count: int, samples: int = 20) -> None:
    """Time a full snapshot, which touches every tracked domain."""
    clock = ManualClock()
    controller = a_controller(clock)
    for index in range(domain_count):
        controller.can_dispatch(DomainName(f"d{index:06d}.example"))

    timings: list[float] = []
    for _ in range(samples):
        start = time.perf_counter()
        controller.snapshot()
        timings.append(time.perf_counter() - start)
    _logger.info(
        "%-34s n=%7d  mean=%8.2f ms  (domains=%d)",
        "snapshot",
        samples,
        statistics.fmean(timings) * 1000,
        domain_count,
    )


def main() -> None:
    """Run every politeness benchmark."""
    configure_logging(LoggingConfig(level="INFO", format=LogFormat.TEXT))
    _logger.info("politeness benchmark: %d operations per phase", OPERATIONS)
    for domain_count in DOMAIN_COUNTS:
        _logger.info("-- %d domains --", domain_count)
        measure_can_dispatch(domain_count)
        measure_consume(domain_count)
        measure_select(domain_count)
        measure_snapshot(domain_count)


if __name__ == "__main__":
    main()
