"""Benchmark consistent-hash ring construction and lookup.

Measures ring construction and domain lookup across 3, 6, and 12 node
clusters using 10,000 generated domains. Deliberately dependency-free: it
uses ``time.perf_counter`` and the project's own structured logging rather
than a benchmark framework.

Run with::

    uv run python scripts/benchmark_hashring.py
"""

import random
import statistics
import time
from collections import Counter
from collections.abc import Callable

from crawler.core.config import LogFormat, LoggingConfig
from crawler.core.logging import configure_logging, get_logger
from crawler.core.value_objects import DomainName, NodeID
from crawler.infrastructure.hashing import ConsistentHashRing

DOMAIN_COUNT = 10_000
NODE_COUNTS = (3, 6, 12)
CONSTRUCTION_REPEATS = 5
LOOKUP_REPEATS = 3
SEED = 20260803

_logger = get_logger("benchmark.hashring")


def generate_domains(count: int, *, seed: int = SEED) -> tuple[DomainName, ...]:
    """Return ``count`` distinct pseudo-random domains, reproducible per seed."""
    rng = random.Random(seed)
    tlds = ("com", "org", "net", "io", "dev")
    seen: set[str] = set()
    domains: list[DomainName] = []
    while len(domains) < count:
        label = "".join(rng.choices("abcdefghijklmnopqrstuvwxyz", k=rng.randint(4, 12)))
        name = f"{label}.{rng.choice(tlds)}"
        if name in seen:
            continue
        seen.add(name)
        domains.append(DomainName(name))
    return tuple(domains)


def time_best(operation: Callable[[], object], repeats: int) -> float:
    """Return the fastest wall-clock duration of ``operation`` in seconds.

    The minimum is reported rather than the mean: it is the measurement least
    polluted by scheduler noise and GC pauses.
    """
    timings: list[float] = []
    for _ in range(repeats):
        start = time.perf_counter()
        operation()
        timings.append(time.perf_counter() - start)
    return min(timings)


def build_ring(node_count: int) -> ConsistentHashRing:
    """Return a ring populated with ``node_count`` nodes."""
    ring = ConsistentHashRing()
    for index in range(node_count):
        ring.add_node(NodeID(f"node-{index:02d}"))
    return ring


def benchmark(node_count: int, domains: tuple[DomainName, ...]) -> None:
    """Measure and log construction and lookup performance for one cluster size."""
    construction_seconds = time_best(lambda: build_ring(node_count), CONSTRUCTION_REPEATS)

    ring = build_ring(node_count)

    def lookup_all() -> None:
        for domain in domains:
            ring.get_owner(domain)

    lookup_seconds = time_best(lookup_all, LOOKUP_REPEATS)
    per_lookup_us = lookup_seconds / len(domains) * 1_000_000
    lookups_per_second = len(domains) / lookup_seconds

    counts = Counter(ring.get_owner(domain) for domain in domains)
    loads = [counts[node_id] for node_id in ring.nodes()]
    fair_share = len(domains) / node_count
    max_deviation = max(abs(load - fair_share) for load in loads) / fair_share

    _logger.info(
        "nodes=%2d  vnodes=%5d  build=%7.2f ms  lookup=%7.2f ms  "
        "per_lookup=%5.2f us  rate=%9.0f/s  spread=%5.1f%%  load(min/med/max)=%d/%d/%d",
        node_count,
        len(ring.virtual_nodes()),
        construction_seconds * 1000,
        lookup_seconds * 1000,
        per_lookup_us,
        lookups_per_second,
        max_deviation * 100,
        min(loads),
        int(statistics.median(loads)),
        max(loads),
    )


def main() -> None:
    """Run the benchmark across every configured cluster size."""
    configure_logging(LoggingConfig(level="INFO", format=LogFormat.TEXT))
    domains = generate_domains(DOMAIN_COUNT)
    _logger.info(
        "consistent hash ring benchmark: %d domains, seed=%d, "
        "construction best-of-%d, lookup best-of-%d",
        len(domains),
        SEED,
        CONSTRUCTION_REPEATS,
        LOOKUP_REPEATS,
    )
    for node_count in NODE_COUNTS:
        benchmark(node_count, domains)


if __name__ == "__main__":
    main()
