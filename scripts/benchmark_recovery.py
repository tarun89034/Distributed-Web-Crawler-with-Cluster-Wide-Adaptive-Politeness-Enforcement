"""Benchmark failure detection and automatic ownership recovery.

Recovery is "rebuild the ring from the surviving nodes", so the question this
answers is whether rebuilding is cheap enough to do on every observation of a
cluster that might have a thousand nodes in it. Four things are measured:

- **Detection** — one :meth:`FailureDetector.evaluate` over a snapshot. Pure
  arithmetic over a mapping, and the step that runs whether or not anything
  is wrong, so it is the one that must stay negligible.
- **Ring rebuild** — removing a node from a ring of 100 and of 1,000, and
  adding it back. This is the operation recovery actually performs, and it is
  ``O(N·V)``: a 1,000-node ring at the default 128 virtual nodes is 128,000
  entries to filter and re-sort.
- **Ownership recomputation** — resolving a large domain set before and after
  a rebuild, which is what a node pays to discover what it now owns. Also
  reports the *fraction* of domains that moved, which is the number
  consistent hashing is judged on: about ``1/N``, and onto surviving nodes
  only.
- **Recovery latency** — a full observe → detect → rebuild cycle, which is
  the figure an operator cares about: how long between a node's absence being
  read and the ring reflecting it.

The virtual-node count dominates rebuild cost, so it is swept as well —
128 is the default, and the sweep shows what raising it for a smoother
distribution actually costs when a node goes away.

Dependency-free: ``time.perf_counter`` and the project's own structured
logging, no benchmark framework, no Redis. Everything here is CPU, which is
the point — recovery deliberately takes no round trip.

Run with::

    uv run python scripts/benchmark_recovery.py
"""

import asyncio
import logging
import statistics
import time
from datetime import UTC, datetime, timedelta
from typing import Final

from crawler.application.services import (
    FailureDetector,
    FailurePolicy,
    MembershipMonitor,
    OwnershipRebuilder,
    OwnershipService,
    RecoveryCoordinator,
)
from crawler.core.config import (
    FailureDetectionConfig,
    LogFormat,
    LoggingConfig,
)
from crawler.core.domain import NodeStatus
from crawler.core.logging import configure_logging, get_logger
from crawler.core.models import Heartbeat, MembershipSnapshot
from crawler.core.value_objects import DomainName, NodeID
from crawler.infrastructure.hashing import ConsistentHashRing, HashRingOwnershipResolver

CLUSTER_SIZES: Final = (100, 1_000)
VIRTUAL_NODE_SWEEP: Final = (32, 128, 512)
DETECT_SAMPLES: Final = 500
REBUILD_SAMPLES: Final = 20
RECOVERY_SAMPLES: Final = 50
DOMAIN_SAMPLE: Final = 20_000
NOW: Final = datetime(2026, 8, 5, 12, 0, 0, tzinfo=UTC)

_logger = get_logger("benchmark.recovery")


def a_clock() -> datetime:
    """Return a fixed instant; the benchmark measures work, not wall time."""
    return NOW


def a_heartbeat(index: int, *, age_seconds: float = 0.0) -> Heartbeat:
    """Return a heartbeat for node ``index``."""
    return Heartbeat(
        node_id=NodeID(f"node-{index:04d}"),
        sequence=index,
        sent_at=NOW - timedelta(seconds=age_seconds),
        status=NodeStatus.ACTIVE,
        version="1.2.3",
    )


def a_snapshot(size: int, *, missing: int = 0) -> MembershipSnapshot:
    """Return a snapshot of ``size`` nodes, the last ``missing`` absent."""
    return MembershipSnapshot.of(
        (a_heartbeat(index) for index in range(size - missing)), observed_at=NOW
    )


def a_policy() -> FailurePolicy:
    """Return a policy with the shipped default thresholds."""
    return FailurePolicy(
        FailureDetectionConfig(),
        # The clock is frozen here, so wall time never advances; the floor is
        # set to zero so the eviction phase measures the observation counts
        # rather than deadlocking against a timeout that can never elapse.
        liveness_timeout_seconds=0.0,
        clock=a_clock,
    )


def node_ids(size: int) -> tuple[NodeID, ...]:
    """Return ``size`` node identifiers."""
    return tuple(NodeID(f"node-{index:04d}") for index in range(size))


def domains(count: int) -> tuple[DomainName, ...]:
    """Return ``count`` distinct domains."""
    return tuple(DomainName(f"site-{index:06d}.example.com") for index in range(count))


class InMemoryHeartbeatRepository:
    """A heartbeat store with no I/O, so the cycle measures only the cycle."""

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
        "%-44s n=%6d  %10.2f us/op  %10.0f ops/s%s",
        name,
        count,
        seconds / count * 1_000_000 if count else 0.0,
        count / seconds if seconds else 0.0,
        extra,
    )


def build_ring(size: int, virtual_nodes: int) -> tuple[OwnershipService, OwnershipRebuilder]:
    """Return an ownership service and rebuilder over a ``size``-node ring."""
    ring = ConsistentHashRing(virtual_nodes_per_node=virtual_nodes)
    ownership = OwnershipService(ring, HashRingOwnershipResolver(ring))
    rebuilder = OwnershipRebuilder(ownership, NodeID("node-0000"), clock=a_clock)
    rebuilder.rebuild(node_ids(size))
    return ownership, rebuilder


def measure_detection(size: int) -> None:
    """Report the cost of judging one observation of a ``size``-node cluster."""
    detector = FailureDetector(a_policy(), clock=a_clock)
    full, degraded = a_snapshot(size), a_snapshot(size, missing=1)
    detector.evaluate(full)

    start = time.perf_counter()
    for index in range(DETECT_SAMPLES):
        detector.evaluate(full if index % 2 else degraded)
    report(f"detect (evaluate, {size} nodes)", DETECT_SAMPLES, time.perf_counter() - start)


def measure_rebuild(size: int, virtual_nodes: int) -> None:
    """Report the cost of removing and re-adding one node at ``size``."""
    _, rebuilder = build_ring(size, virtual_nodes)
    survivors, everyone = node_ids(size)[:-1], node_ids(size)

    start = time.perf_counter()
    for _ in range(REBUILD_SAMPLES):
        rebuilder.rebuild(survivors)
        rebuilder.rebuild(everyone)
    elapsed = time.perf_counter() - start
    report(
        f"ring rebuild ({size} nodes, v={virtual_nodes})",
        REBUILD_SAMPLES * 2,
        elapsed,
        f"  entries={size * virtual_nodes}",
    )


def measure_ownership_recomputation(size: int) -> None:
    """Report what a node pays to rediscover ownership after a rebuild.

    Also reports the fraction of domains that moved, which is the property
    that makes recomputation an acceptable answer at all: remove one node of
    ``N`` and about ``1/N`` of the keyspace changes hands.
    """
    ownership, rebuilder = build_ring(size, 128)
    sample = domains(DOMAIN_SAMPLE)

    start = time.perf_counter()
    before = {domain: ownership.owner_for(domain) for domain in sample}
    elapsed = time.perf_counter() - start
    report(f"resolve ownership ({size} nodes)", DOMAIN_SAMPLE, elapsed)

    result = rebuilder.rebuild(node_ids(size)[:-1], domains=sample)
    after = {domain: ownership.owner_for(domain) for domain in sample}
    moved = sum(1 for domain in sample if before[domain] != after[domain])

    # The reported duration is the rebuild *plus* resolving every sampled
    # domain twice to see what moved, which dominates it at this sample size.
    # The ring work alone is the "ring rebuild" row above.
    _logger.info(
        "%-44s n=%6d  moved=%6d (%5.2f%%)  ideal=%5.2f%%  rebuild+measure=%7.2f ms",
        f"reassignment ({size} nodes, 1 removed)",
        DOMAIN_SAMPLE,
        moved,
        moved / DOMAIN_SAMPLE * 100,
        100 / size,
        result.duration_seconds * 1000,
    )
    rebuilder.rebuild(node_ids(size))


async def measure_recovery_latency(size: int) -> None:
    """Report end-to-end latency for one observe → detect → rebuild cycle."""
    repository = InMemoryHeartbeatRepository()
    for index in range(size):
        await repository.publish_heartbeat(a_heartbeat(index))

    ring = ConsistentHashRing(virtual_nodes_per_node=128)
    ownership = OwnershipService(ring, HashRingOwnershipResolver(ring))
    coordinator = RecoveryCoordinator(
        MembershipMonitor(repository, clock=a_clock),
        FailureDetector(a_policy(), clock=a_clock),
        OwnershipRebuilder(ownership, NodeID("node-0000"), clock=a_clock),
    )

    # One warm-up cycle, excluded. The first cycle populates an empty ring
    # with every node, which is ring *construction* and is measured on its
    # own above; folding it into the steady-state figure would report the
    # cost of starting up as the cost of running.
    await coordinator.run_once()

    samples: list[float] = []
    for _ in range(RECOVERY_SAMPLES):
        start = time.perf_counter()
        await coordinator.run_once()
        samples.append(time.perf_counter() - start)

    ordered = sorted(samples)
    _logger.info(
        "%-44s n=%6d  mean=%8.3f ms  p95=%8.3f ms  %8.0f cycles/s",
        f"recovery cycle (steady, {size} nodes)",
        len(samples),
        statistics.fmean(samples) * 1000,
        ordered[int(len(ordered) * 0.95)] * 1000,
        len(samples) / sum(samples),
    )


async def measure_eviction_latency(size: int) -> None:
    """Report the latency of the cycle that actually evicts a node.

    Separated from the steady-state figure because they are different
    operations: a healthy cycle observes, judges, and finds nothing to do,
    while this one also rebuilds a ring of ``size * 128`` entries. Recovery is
    the second number, and it happens once per failure rather than once per
    tick.
    """
    repository = InMemoryHeartbeatRepository()
    for index in range(size):
        await repository.publish_heartbeat(a_heartbeat(index))

    ring = ConsistentHashRing(virtual_nodes_per_node=128)
    ownership = OwnershipService(ring, HashRingOwnershipResolver(ring))
    policy = a_policy()
    coordinator = RecoveryCoordinator(
        MembershipMonitor(repository, clock=a_clock),
        FailureDetector(policy, clock=a_clock),
        OwnershipRebuilder(ownership, NodeID("node-0000"), clock=a_clock),
    )
    await coordinator.run_once()

    # Silence the last node, then run exactly enough cycles to evict it.
    await repository.delete_heartbeat(NodeID(f"node-{size - 1:04d}"))
    elapsed = 0.0
    evicted = 0
    for _ in range(policy.unavailable_threshold):
        start = time.perf_counter()
        cycle = await coordinator.run_once()
        elapsed += time.perf_counter() - start
        evicted = len(cycle.report.unavailable_nodes)

    _logger.info(
        "%-44s n=%6d  total=%8.3f ms  ring=%6d  evicted=%d",
        f"recovery cycle (eviction, {size} nodes)",
        policy.unavailable_threshold,
        elapsed * 1000,
        len(ownership.ring_snapshot().nodes),
        evicted,
    )


async def main() -> None:
    """Run every phase and report."""
    # The crawler's own loggers are quietened to WARNING: a rebuild of a
    # 1,000-node ring emits a line per registration, and 20 rebuilds of it
    # would bury every measurement in a hundred thousand log records — which
    # would also be measuring the logging rather than the rebuild.
    configure_logging(LoggingConfig(level="WARNING", format=LogFormat.TEXT))
    _logger.setLevel(logging.INFO)
    _logger.info("failure detection and ownership recovery benchmark")

    _logger.info("-- detection (pure arithmetic, runs every observation) --")
    for size in CLUSTER_SIZES:
        measure_detection(size)

    _logger.info("-- ring rebuild (the operation recovery performs) --")
    for size in CLUSTER_SIZES:
        for virtual_nodes in VIRTUAL_NODE_SWEEP:
            measure_rebuild(size, virtual_nodes)

    _logger.info("-- ownership recomputation and reassignment --")
    for size in CLUSTER_SIZES:
        measure_ownership_recomputation(size)

    _logger.info("-- end-to-end recovery latency --")
    for size in CLUSTER_SIZES:
        await measure_recovery_latency(size)
        await measure_eviction_latency(size)


if __name__ == "__main__":
    asyncio.run(main())
