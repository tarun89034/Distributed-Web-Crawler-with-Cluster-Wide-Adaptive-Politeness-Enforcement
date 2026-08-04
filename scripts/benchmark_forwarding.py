"""Benchmark cross-node forwarding.

Measures what it costs to hand a URL to the node that owns it: 1,000 and
10,000 forwarded URLs, sequential and concurrent, plus serialization cost on
its own and what connection pooling is worth.

Two complete crawler nodes are started by the script itself and talk over
loopback, so the numbers reflect serialization, request handling, and pool
overhead rather than anyone's network. A real deployment adds a round trip
per envelope that loopback does not have, so treat throughput here as the
ceiling the implementation allows rather than a forecast.

Dependency-free: ``time.perf_counter`` and the project's own structured
logging, no benchmark framework.

Run with::

    uv run python scripts/benchmark_forwarding.py
"""

import asyncio
import socket
import statistics
import time
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Final

from crawler.application.services import ForwardingService, SchedulerService
from crawler.core.config import (
    CrawlerConfig,
    ForwardingConfig,
    FrontierConfig,
    LogFormat,
    LoggingConfig,
)
from crawler.core.logging import configure_logging, get_logger
from crawler.core.models import ForwardingEnvelope, QueueEntry
from crawler.core.value_objects import URL, NodeID
from crawler.infrastructure.network import (
    BoundedEnvelopeRegistry,
    EnvelopeSerializer,
    ForwardingClient,
    ForwardingServer,
)
from crawler.infrastructure.scheduling import LocalFrontier

SMALL: Final = 1_000
LARGE: Final = 10_000
CONCURRENCY: Final = 64
NOW: Final = datetime(2026, 8, 4, 12, 0, 0, tzinfo=UTC)

SENDER: Final = NodeID("node-a")
RECEIVER: Final = NodeID("node-b")

_logger = get_logger("benchmark.forwarding")


def reserve_port() -> int:
    """Return a free TCP port on loopback."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
    return port


def a_config(port: int, peers: dict[str, str]) -> ForwardingConfig:
    """Return forwarding settings sized for the benchmark."""
    return ForwardingConfig(
        listen_host="127.0.0.1",
        listen_port=port,
        peers=peers,
        connect_timeout_seconds=2.0,
        total_timeout_seconds=10.0,
        max_connections=256,
        max_connections_per_host=CONCURRENCY,
        max_envelope_bytes=64 * 1024,
        # Large enough that the whole run stays inside the window, so
        # duplicate suppression is measured rather than accidentally skipped.
        seen_envelope_capacity=LARGE * 2,
        max_retry_attempts=3,
        retry_base_delay_seconds=0.05,
        retry_max_delay_seconds=1.0,
    )


def crawler_settings(node_id: str) -> CrawlerConfig:
    """Return identity settings for a benchmark node."""
    return CrawlerConfig(
        node_id=node_id,
        max_depth=3,
        max_concurrent_fetches=CONCURRENCY,
        user_agent="DistributedCrawler/1.0",
        request_timeout_seconds=15.0,
    )


def an_envelope(index: int) -> ForwardingEnvelope:
    """Return a distinct envelope addressed to the receiving node."""
    return ForwardingEnvelope(
        destination_node=RECEIVER,
        entry=QueueEntry(
            url=URL(f"https://example.com/page/{index}"),
            depth=index % 5,
            discovered_at=NOW,
        ),
        created_at=NOW,
        metadata={"source_node": SENDER.value},
    )


@dataclass(slots=True)
class Cluster:
    """The two nodes under measurement."""

    client: ForwardingClient
    sender: ForwardingService
    receiver_frontier: LocalFrontier
    server: ForwardingServer

    async def drain(self) -> int:
        """Empty the receiving frontier and return how much was in it."""
        drained = 0
        while await self.receiver_frontier.dequeue() is not None:
            drained += 1
        return drained


@asynccontextmanager
async def cluster() -> AsyncIterator[Cluster]:
    """Start a sending and a receiving node, and stop both afterwards."""
    port = reserve_port()
    peers = {RECEIVER.value: f"http://127.0.0.1:{port}"}
    serializer = EnvelopeSerializer()

    receiver_frontier = LocalFrontier(FrontierConfig(max_size=LARGE * 4, aging_interval_cycles=100))
    receiver_client = ForwardingClient.from_config(
        a_config(port, {}), crawler_settings(RECEIVER.value), RECEIVER, serializer=serializer
    )
    receiver_service = ForwardingService(
        receiver_client,
        BoundedEnvelopeRegistry(LARGE * 2),
        SchedulerService(receiver_frontier),
        RECEIVER,
    )
    server = ForwardingServer(
        receiver_service, a_config(port, peers), RECEIVER, serializer=serializer
    )

    sender_client = ForwardingClient.from_config(
        a_config(0, peers), crawler_settings(SENDER.value), SENDER, serializer=serializer
    )
    sender_service = ForwardingService(
        sender_client,
        BoundedEnvelopeRegistry(16),
        SchedulerService(LocalFrontier(FrontierConfig(max_size=16, aging_interval_cycles=100))),
        SENDER,
    )

    await server.start()
    try:
        yield Cluster(sender_client, sender_service, receiver_frontier, server)
    finally:
        await server.aclose()
        await sender_client.aclose()
        await receiver_client.aclose()


def report(name: str, samples: Sequence[float], extra: str = "") -> None:
    """Log the latency spread and throughput for one phase."""
    ordered = sorted(samples)
    total = sum(samples)
    _logger.info(
        "%-34s n=%6d  mean=%7.3f ms  p50=%7.3f ms  p95=%7.3f ms  rate=%8.0f env/s%s",
        name,
        len(samples),
        statistics.fmean(samples) * 1000,
        ordered[len(ordered) // 2] * 1000,
        ordered[int(len(ordered) * 0.95)] * 1000,
        len(samples) / total if total else 0.0,
        extra,
    )


async def timed_forward(service: ForwardingService, envelope: ForwardingEnvelope) -> float:
    """Forward ``envelope`` and return how long it took in seconds."""
    start = time.perf_counter()
    await service.forward(envelope)
    return time.perf_counter() - start


async def measure_sequential(node: Cluster, count: int) -> None:
    """Report per-envelope latency with one forward in flight at a time."""
    samples = [await timed_forward(node.sender, an_envelope(index)) for index in range(count)]
    delivered = await node.drain()
    report(f"{count} sequential", samples, f"  delivered={delivered}")


async def measure_concurrent(node: Cluster, count: int) -> None:
    """Report latency and wall time with many forwards in flight."""
    start = time.perf_counter()
    samples: list[float] = []
    # Bounded batches rather than one gather of `count`: an unbounded fan-out
    # measures how many coroutines the loop can hold, not how fast forwarding
    # is, and it would exceed the connection pool by orders of magnitude.
    for offset in range(0, count, CONCURRENCY):
        batch = range(offset, min(offset + CONCURRENCY, count))
        samples.extend(
            await asyncio.gather(*(timed_forward(node.sender, an_envelope(i)) for i in batch))
        )
    wall = time.perf_counter() - start
    delivered = await node.drain()
    report(
        f"{count} concurrent ({CONCURRENCY} at once)",
        samples,
        f"  wall={wall * 1000:.0f} ms  effective={count / wall:.0f} env/s  delivered={delivered}",
    )


def measure_serialization(count: int) -> None:
    """Report what encoding and decoding cost on their own.

    Worth separating: it is the part that would change if the wire format
    changed, and the only part that is pure CPU.
    """
    serializer = EnvelopeSerializer()
    envelopes = [an_envelope(index) for index in range(count)]

    start = time.perf_counter()
    encoded = [serializer.encode(envelope) for envelope in envelopes]
    encode_seconds = time.perf_counter() - start

    start = time.perf_counter()
    for payload in encoded:
        serializer.decode(payload)
    decode_seconds = time.perf_counter() - start

    _logger.info(
        "%-34s n=%6d  encode=%6.2f µs  decode=%6.2f µs  payload=%4d bytes",
        "serialization round trip",
        count,
        encode_seconds / count * 1_000_000,
        decode_seconds / count * 1_000_000,
        statistics.fmean(len(payload) for payload in encoded),
    )


async def measure_duplicate_suppression(node: Cluster, count: int) -> None:
    """Report the cost of a redelivery the receiver recognises.

    A duplicate skips the frontier entirely, so it should be no slower than a
    first delivery and is the cheap path a retry storm actually takes.
    """
    envelopes = [an_envelope(index) for index in range(count)]
    for envelope in envelopes:
        await node.sender.forward(envelope)
    await node.drain()

    samples = [await timed_forward(node.sender, envelope) for envelope in envelopes]
    still_queued = await node.drain()
    report(f"{count} duplicates", samples, f"  enqueued_again={still_queued}")


async def main() -> None:
    """Run every forwarding benchmark against a local two-node cluster."""
    # The crawler's own loggers are quietened to WARNING while this runs.
    # Forwarding narrates every envelope at INFO, and 20,000 formatted
    # records interleaved with the work would not merely be unreadable — they
    # would be measured, and the report would be partly a benchmark of the
    # logging handler.
    configure_logging(LoggingConfig(level="WARNING", format=LogFormat.TEXT))
    _logger.setLevel("INFO")
    measure_serialization(SMALL)
    async with cluster() as node:
        _logger.info("forwarding benchmark against %s", node.server.base_url)
        await measure_sequential(node, SMALL)
        await measure_concurrent(node, SMALL)
        await measure_concurrent(node, LARGE)
        await measure_duplicate_suppression(node, SMALL)


if __name__ == "__main__":
    asyncio.run(main())
