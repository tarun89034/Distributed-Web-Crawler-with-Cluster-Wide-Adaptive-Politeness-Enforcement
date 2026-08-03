"""Benchmark Redis coordination latency.

Measures heartbeat write, heartbeat read, and ring load latency against the
configured Redis server. Dependency-free: ``time.perf_counter`` and the
project's own structured logging, no benchmark framework.

Run against a real server for meaningful numbers::

    CRAWLER_REDIS_HOST=localhost uv run python scripts/benchmark_redis.py

If no server is reachable the benchmark falls back to an in-process
``fakeredis`` and says so loudly — those numbers measure serialization and
adapter overhead only, with no network or server work in them.
"""

import asyncio
import statistics
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Final

from crawler.core.config import ConfigLoader, EnvironmentConfigSource, LogFormat, LoggingConfig
from crawler.core.logging import configure_logging, get_logger
from crawler.core.models import Heartbeat
from crawler.core.value_objects import NodeID
from crawler.infrastructure.persistence import (
    RedisConnectionProvider,
    RedisHeartbeatRepository,
    RedisOwnershipRepository,
    RetryPolicy,
)

OPERATIONS: Final = 2_000
RING_NODES: Final = 12
RING_LOADS: Final = 500

_logger = get_logger("benchmark.redis")


async def measure(name: str, operation: Callable[[int], Awaitable[None]], iterations: int) -> None:
    """Run ``operation`` ``iterations`` times and log the latency spread."""
    samples: list[float] = []
    for index in range(iterations):
        start = time.perf_counter()
        await operation(index)
        samples.append((time.perf_counter() - start) * 1_000_000)
    samples.sort()
    _logger.info(
        "%-22s n=%5d  mean=%8.1f us  p50=%8.1f us  p95=%8.1f us  max=%9.1f us  rate=%8.0f/s",
        name,
        iterations,
        statistics.fmean(samples),
        samples[len(samples) // 2],
        samples[int(len(samples) * 0.95)],
        samples[-1],
        1_000_000 / statistics.fmean(samples),
    )


async def run(provider: RedisConnectionProvider) -> None:
    """Execute every benchmark against ``provider``."""
    policy = RetryPolicy(
        max_attempts=1, base_delay_seconds=0.01, max_delay_seconds=0.1, jitter=False
    )
    heartbeats = RedisHeartbeatRepository(provider, policy, ttl_seconds=30.0)
    membership = RedisOwnershipRepository(provider, policy)
    now = datetime.now(UTC)

    async def write_heartbeat(index: int) -> None:
        await heartbeats.publish_heartbeat(
            Heartbeat(node_id=NodeID(f"node-{index % 64:03d}"), sequence=index, sent_at=now)
        )

    async def read_heartbeat(index: int) -> None:
        await heartbeats.load_heartbeat(NodeID(f"node-{index % 64:03d}"))

    async def load_ring(_: int) -> None:
        await membership.list_nodes()

    await measure("heartbeat write", write_heartbeat, OPERATIONS)
    await measure("heartbeat read", read_heartbeat, OPERATIONS)

    for index in range(RING_NODES):
        await membership.add_node(NodeID(f"node-{index:03d}"))
    await measure(f"ring load ({RING_NODES} nodes)", load_ring, RING_LOADS)


async def main() -> None:
    """Connect to Redis (or fall back to fakeredis) and run the benchmark."""
    configure_logging(LoggingConfig(level="INFO", format=LogFormat.TEXT))
    config = ConfigLoader(EnvironmentConfigSource()).load()

    provider = RedisConnectionProvider.from_config(config.redis)
    if await provider.health_check():
        _logger.info(
            "benchmarking against redis at %s:%d",
            config.redis.host,
            config.redis.port,
        )
        async with provider:
            await run(provider)
        return

    await provider.aclose()
    _logger.warning(
        "no redis at %s:%d — falling back to in-process fakeredis; the numbers "
        "below exclude all network and server cost and are NOT representative "
        "of a deployed cluster",
        config.redis.host,
        config.redis.port,
    )
    import fakeredis.aioredis

    fallback = RedisConnectionProvider(fakeredis.aioredis.FakeRedis(decode_responses=True))
    async with fallback:
        await run(fallback)


if __name__ == "__main__":
    asyncio.run(main())
