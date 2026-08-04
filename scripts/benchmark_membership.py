"""Benchmark cluster heartbeat publication and membership observation.

Measures the two operations the observation layer performs, at cluster sizes
a deployment might actually reach: publish throughput, and how long it takes
to scan every heartbeat in a 100-node and a 1,000-node cluster.

The scan is the number that matters. Publishing is one write per node and
costs the same however large the cluster is; observing reads *all* of them,
so it is the operation whose cost grows with the thing being measured — and
the one that sets how often a cluster this size can afford to be observed.

Two backends are measured where possible:

- **In-memory** — the snapshot arithmetic alone: building a snapshot from N
  heartbeats and diffing it against the previous one. This bounds how fast
  observation could ever be, and is the part that is pure CPU.
- **Redis** — the same work through ``SCAN`` and ``MGET``, which is what a
  deployment actually pays. Measured only if a server is reachable.

Dependency-free: ``time.perf_counter`` and the project's own structured
logging, no benchmark framework.

Run with::

    uv run python scripts/benchmark_membership.py
    CRAWLER_REDIS_HOST=localhost uv run python scripts/benchmark_membership.py
"""

import asyncio
import os
import statistics
import time
from datetime import UTC, datetime, timedelta
from typing import Final

from crawler.application.services import HeartbeatPublisher, MembershipMonitor

# LogFormat/LoggingConfig/RedisConfig come from the same package; imported
# separately to keep the domain imports above readable.
from crawler.core.config import LogFormat, LoggingConfig, RedisConfig
from crawler.core.domain import NodeStatus
from crawler.core.logging import configure_logging, get_logger
from crawler.core.models import Heartbeat, MembershipSnapshot
from crawler.core.value_objects import NodeID
from crawler.infrastructure.persistence import (
    RedisConnectionProvider,
    RedisHeartbeatRepository,
    RetryPolicy,
)

CLUSTER_SIZES: Final = (100, 1_000)
PUBLISH_SAMPLES: Final = 5_000
OBSERVE_SAMPLES: Final = 200
REDIS_OBSERVE_SAMPLES: Final = 20
NOW: Final = datetime(2026, 8, 4, 12, 0, 0, tzinfo=UTC)

_logger = get_logger("benchmark.membership")


def a_clock() -> datetime:
    """Return a fixed instant; the benchmark measures work, not wall time."""
    return NOW


def a_heartbeat(index: int) -> Heartbeat:
    """Return a heartbeat for node ``index``."""
    return Heartbeat(
        node_id=NodeID(f"node-{index:04d}"),
        sequence=index,
        sent_at=NOW - timedelta(seconds=index % 30),
        status=NodeStatus.ACTIVE,
        version="1.2.3",
    )


class InMemoryHeartbeatRepository:
    """A heartbeat store with no I/O, for measuring the arithmetic alone."""

    __slots__ = ("stored",)

    def __init__(self) -> None:
        self.stored: dict[NodeID, Heartbeat] = {}

    async def publish_heartbeat(self, heartbeat: Heartbeat) -> None:
        """Record ``heartbeat`` as its node's latest signal."""
        self.stored[heartbeat.node_id] = heartbeat

    async def load_heartbeat(self, node_id: NodeID) -> Heartbeat | None:
        """Return ``node_id``'s heartbeat, if stored."""
        return self.stored.get(node_id)

    async def delete_heartbeat(self, node_id: NodeID) -> None:
        """Remove ``node_id``'s heartbeat."""
        self.stored.pop(node_id, None)

    async def latest_for_all(self) -> tuple[Heartbeat, ...]:
        """Return every stored heartbeat."""
        return tuple(self.stored.values())


def report(name: str, count: int, seconds: float, extra: str = "") -> None:
    """Log throughput and per-operation cost for one phase."""
    _logger.info(
        "%-36s n=%6d  %9.2f us/op  %10.0f ops/s%s",
        name,
        count,
        seconds / count * 1_000_000 if count else 0.0,
        count / seconds if seconds else 0.0,
        extra,
    )


async def measure_publish_throughput() -> None:
    """Report how fast a node can announce itself, store overhead excluded."""
    repository = InMemoryHeartbeatRepository()
    publisher = HeartbeatPublisher(repository, NodeID("node-0000"), version="1.2.3", clock=a_clock)

    start = time.perf_counter()
    for _ in range(PUBLISH_SAMPLES):
        await publisher.publish()
    report("publish (in-memory)", PUBLISH_SAMPLES, time.perf_counter() - start)


async def measure_snapshot_construction(size: int) -> None:
    """Report the cost of freezing ``size`` heartbeats into a snapshot."""
    heartbeats = [a_heartbeat(index) for index in range(size)]

    start = time.perf_counter()
    for _ in range(OBSERVE_SAMPLES):
        MembershipSnapshot.of(heartbeats, observed_at=NOW)
    elapsed = time.perf_counter() - start
    report(f"snapshot build ({size} nodes)", OBSERVE_SAMPLES, elapsed)


def measure_snapshot_comparison(size: int) -> None:
    """Report the cost of diffing two snapshots of ``size`` nodes.

    The comparison is what turns a pair of observations into "who appeared"
    and "who went missing", and it runs on every observation, so it is worth
    knowing it stays negligible beside the scan that feeds it.
    """
    previous = MembershipSnapshot.of((a_heartbeat(index) for index in range(size)), observed_at=NOW)
    # One node gone, one arrived: the ordinary case, not the degenerate one.
    current = MembershipSnapshot.of(
        (a_heartbeat(index) for index in range(1, size + 1)), observed_at=NOW
    )

    start = time.perf_counter()
    for _ in range(OBSERVE_SAMPLES):
        current.appeared_since(previous)
        current.disappeared_since(previous)
    elapsed = time.perf_counter() - start
    report(
        f"snapshot compare ({size} nodes)",
        OBSERVE_SAMPLES,
        elapsed,
        f"  appeared={len(current.appeared_since(previous))}"
        f" disappeared={len(current.disappeared_since(previous))}",
    )


async def measure_observation(size: int) -> None:
    """Report end-to-end observation latency for a ``size``-node cluster."""
    repository = InMemoryHeartbeatRepository()
    for index in range(size):
        await repository.publish_heartbeat(a_heartbeat(index))
    monitor = MembershipMonitor(repository, clock=a_clock)

    samples: list[float] = []
    for _ in range(OBSERVE_SAMPLES):
        start = time.perf_counter()
        await monitor.observe()
        samples.append(time.perf_counter() - start)

    ordered = sorted(samples)
    _logger.info(
        "%-36s n=%6d  mean=%8.3f ms  p95=%8.3f ms  %8.0f observations/s",
        f"observe (in-memory, {size} nodes)",
        len(samples),
        statistics.fmean(samples) * 1000,
        ordered[int(len(ordered) * 0.95)] * 1000,
        len(samples) / sum(samples),
    )


def redis_settings() -> RedisConfig:
    """Return connection settings from the environment, with local defaults."""
    return RedisConfig(
        host=os.environ.get("CRAWLER_REDIS_HOST", "localhost"),
        port=int(os.environ.get("CRAWLER_REDIS_PORT", "6379")),
        db=int(os.environ.get("CRAWLER_REDIS_DB", "0")),
        password=os.environ.get("CRAWLER_REDIS_PASSWORD"),
        connection_timeout_seconds=2.0,
        max_connections=32,
        max_retry_attempts=1,
        retry_base_delay_seconds=0.05,
        retry_max_delay_seconds=1.0,
    )


async def measure_redis(size: int, repository: RedisHeartbeatRepository) -> None:
    """Report observation latency for ``size`` nodes through the real store."""
    for index in range(size):
        await repository.publish_heartbeat(a_heartbeat(index))

    monitor = MembershipMonitor(repository, clock=a_clock)
    samples: list[float] = []
    observed = 0
    for _ in range(REDIS_OBSERVE_SAMPLES):
        start = time.perf_counter()
        snapshot = await monitor.observe()
        samples.append(time.perf_counter() - start)
        observed = snapshot.cluster_size

    ordered = sorted(samples)
    _logger.info(
        "%-36s n=%6d  mean=%8.2f ms  p95=%8.2f ms  observed=%d",
        f"observe (redis, {size} nodes)",
        len(samples),
        statistics.fmean(samples) * 1000,
        ordered[int(len(ordered) * 0.95)] * 1000,
        observed,
    )


async def measure_redis_publish(repository: RedisHeartbeatRepository) -> None:
    """Report publish throughput through the real store."""
    publisher = HeartbeatPublisher(repository, NodeID("node-0000"), version="1.2.3", clock=a_clock)
    samples = 500
    start = time.perf_counter()
    for _ in range(samples):
        await publisher.publish()
    report("publish (redis, sequential)", samples, time.perf_counter() - start)


async def run_redis_section() -> None:
    """Measure the store-backed path, if a server is reachable."""
    settings = redis_settings()
    async with RedisConnectionProvider.from_config(settings) as provider:
        if not await provider.health_check():
            _logger.info(
                "%-36s skipped: no Redis reachable at %s:%d "
                "(set CRAWLER_REDIS_HOST to include this section)",
                "redis",
                settings.host,
                settings.port,
            )
            return

        policy = RetryPolicy(max_attempts=1, base_delay_seconds=0.01, max_delay_seconds=0.1)
        repository = RedisHeartbeatRepository(provider, policy, ttl_seconds=300.0)
        await measure_redis_publish(repository)
        for size in CLUSTER_SIZES:
            await _clear_heartbeats(provider)
            await measure_redis(size, repository)
        await _clear_heartbeats(provider)


async def _clear_heartbeats(provider: RedisConnectionProvider) -> None:
    """Remove every heartbeat key, so each cluster size starts clean."""
    cursor = 0
    while True:
        cursor, keys = await provider.client.scan(cursor=cursor, match="heartbeat:*", count=512)
        if keys:
            await provider.client.delete(*keys)
        if cursor == 0:
            return


async def main() -> None:
    """Run every observation benchmark."""
    # The crawler's own loggers are quietened: observation narrates every
    # snapshot at INFO, and measuring those records rather than the work
    # would make this a benchmark of the logging handler.
    configure_logging(LoggingConfig(level="WARNING", format=LogFormat.TEXT))
    _logger.setLevel("INFO")

    _logger.info("membership benchmark: cluster sizes %s", list(CLUSTER_SIZES))
    await measure_publish_throughput()
    for size in CLUSTER_SIZES:
        await measure_snapshot_construction(size)
        measure_snapshot_comparison(size)
        await measure_observation(size)
    await run_redis_section()


if __name__ == "__main__":
    asyncio.run(main())
