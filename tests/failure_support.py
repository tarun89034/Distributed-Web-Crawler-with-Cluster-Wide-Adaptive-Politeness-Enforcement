"""Helpers for the failure-detection and ownership-recovery tests.

Two commitments run through this module, and both exist so the suite cannot
become flaky.

**There is no timing.** Every clock is injected and every observation is
taken because a test asked for one. A node "goes quiet" by having its
heartbeat removed from a store, not by a test waiting for a TTL; a node is
"suspected after three observations" because the test drove three
observations, not because it slept. No assertion anywhere in
``test_failure_detection.py`` compares a measured duration against a bound.

**A cluster is a cluster.** :class:`ClusterNode` assembles the same objects
the composition root does — publisher, monitor, detector, rebuilder,
coordinator, ring, router — over a shared store, so several of them running
against one :class:`SharedStore` really do observe each other. What the tests
exercise is the wiring the production node uses, not a rehearsal of it.
"""

from collections.abc import Iterable, Sequence
from datetime import UTC, datetime, timedelta
from typing import Final

from crawler.application.services import (
    FailureDetector,
    FailurePolicy,
    HeartbeatPublisher,
    MembershipMonitor,
    OwnershipRebuilder,
    OwnershipService,
    RecoveryCoordinator,
    RoutingService,
    SchedulerService,
)
from crawler.core.config import FailureDetectionConfig, FrontierConfig, RateLimiterConfig
from crawler.core.domain import NodeStatus
from crawler.core.models import FailureReport, Heartbeat, MembershipSnapshot, RecoveryCycle
from crawler.core.value_objects import DomainName, NodeID
from crawler.infrastructure.hashing import ConsistentHashRing, HashRingOwnershipResolver
from crawler.infrastructure.scheduling import (
    ConstantRatePolicy,
    LocalFrontier,
    PolitenessController,
)

#: Fixed origin for every timeline in these tests.
START: Final = datetime(2026, 8, 5, 9, 0, 0, tzinfo=UTC)

#: Small enough to keep tests short, large enough that the gap between
#: suspicion and unavailability is a real interval rather than an artefact.
SUSPECT_AFTER: Final = 2
UNAVAILABLE_AFTER: Final = 4

#: Low enough that the observation counts, not the wall clock, decide when a
#: node is evicted. Tests about the floor raise it deliberately; every other
#: test would otherwise be silently testing two policies at once.
LIVENESS_TIMEOUT: Final = 0.5


class FakeClock:
    """A clock a test moves by hand."""

    __slots__ = ("_now",)

    def __init__(self, start: datetime = START) -> None:
        self._now = start

    def __call__(self) -> datetime:
        return self._now

    def advance(self, seconds: float) -> datetime:
        """Move time forward and return the new instant."""
        self._now += timedelta(seconds=seconds)
        return self._now


class SharedStore:
    """An in-memory :class:`HeartbeatRepository` several nodes can share.

    Satisfies the port structurally, like the fake the observation tests use.
    It adds two things this milestone needs and that one did not:

    :meth:`silence` removes a node's heartbeat, which is what a lapsed TTL
    looks like to a reader — the mechanism by which a node "goes away"
    without any test having to wait.

    :attr:`partitioned` hides a set of nodes from *readers*, without touching
    what is stored. That is the shape of a real partition and not the shape
    of a failure: the hidden nodes go on publishing perfectly, and only this
    observer's view of them is affected. A test can therefore give two
    observers different views of one cluster, which is the only way to check
    that a partition does not produce agreement it has not earned.
    """

    __slots__ = ("fail_on_scan", "partitioned", "scans", "stored")

    def __init__(self) -> None:
        self.stored: dict[NodeID, Heartbeat] = {}
        self.partitioned: set[NodeID] = set()
        self.scans = 0
        self.fail_on_scan: Exception | None = None

    async def publish_heartbeat(self, heartbeat: Heartbeat) -> None:
        """Record ``heartbeat`` as its node's latest signal."""
        self.stored[heartbeat.node_id] = heartbeat

    async def load_heartbeat(self, node_id: NodeID) -> Heartbeat | None:
        """Return ``node_id``'s heartbeat, if stored and visible."""
        if node_id in self.partitioned:
            return None
        return self.stored.get(node_id)

    async def delete_heartbeat(self, node_id: NodeID) -> None:
        """Remove ``node_id``'s heartbeat."""
        self.stored.pop(node_id, None)

    async def latest_for_all(self) -> tuple[Heartbeat, ...]:
        """Return every visible heartbeat."""
        self.scans += 1
        if self.fail_on_scan is not None:
            raise self.fail_on_scan
        return tuple(
            heartbeat
            for node_id, heartbeat in self.stored.items()
            if node_id not in self.partitioned
        )

    def silence(self, *nodes: str) -> None:
        """Drop these nodes' heartbeats, as an expiring TTL would."""
        for node in nodes:
            self.stored.pop(NodeID(node), None)

    def partition(self, *nodes: str) -> None:
        """Hide these nodes from readers without changing what they publish."""
        self.partitioned.update(NodeID(node) for node in nodes)

    def heal(self, *nodes: str) -> None:
        """Make hidden nodes visible again."""
        for node in nodes:
            self.partitioned.discard(NodeID(node))


def a_policy(
    *,
    enabled: bool = True,
    suspect_threshold: int = SUSPECT_AFTER,
    unavailable_threshold: int = UNAVAILABLE_AFTER,
    heartbeat_timeout_seconds: float = 30.0,
    keep_suspected_in_ring: bool = True,
    liveness_timeout_seconds: float = LIVENESS_TIMEOUT,
    clock: FakeClock | None = None,
) -> FailurePolicy:
    """Return a policy with test-sized thresholds.

    The liveness floor defaults low enough that the observation counts are
    what decide, so a test about thresholds is about thresholds. Tests that
    care about the floor raise it explicitly.
    """
    return FailurePolicy(
        FailureDetectionConfig(
            enabled=enabled,
            heartbeat_timeout_seconds=heartbeat_timeout_seconds,
            suspect_threshold=suspect_threshold,
            unavailable_threshold=unavailable_threshold,
            keep_suspected_in_ring=keep_suspected_in_ring,
        ),
        liveness_timeout_seconds=liveness_timeout_seconds,
        clock=clock if clock is not None else FakeClock(),
    )


def a_heartbeat(
    node: str,
    *,
    sequence: int = 1,
    sent_at: datetime = START,
    status: NodeStatus = NodeStatus.ACTIVE,
    version: str = "1.2.3",
) -> Heartbeat:
    """Return a heartbeat for ``node``."""
    return Heartbeat(
        node_id=NodeID(node),
        sequence=sequence,
        sent_at=sent_at,
        status=status,
        version=version,
    )


def a_snapshot(
    *nodes: str, observed_at: datetime = START, age_seconds: float = 0.0
) -> MembershipSnapshot:
    """Return a snapshot in which ``nodes`` published ``age_seconds`` ago.

    ``age_seconds`` is what makes staleness testable independently of
    absence: a node can be in the snapshot and still be judged missing.
    """
    sent_at = observed_at - timedelta(seconds=age_seconds)
    return MembershipSnapshot.of(
        [a_heartbeat(node, sent_at=sent_at) for node in nodes], observed_at=observed_at
    )


def observe(
    detector: FailureDetector,
    *nodes: str,
    at: datetime = START,
    age_seconds: float = 0.0,
) -> FailureReport:
    """Drive one observation in which exactly ``nodes`` were present."""
    return detector.evaluate(a_snapshot(*nodes, observed_at=at, age_seconds=age_seconds))


def observe_repeatedly(
    detector: FailureDetector,
    *nodes: str,
    times: int,
    start: datetime = START,
    interval_seconds: float = 1.0,
) -> None:
    """Drive ``times`` consecutive observations, one second apart by default."""
    for tick in range(times):
        observe(detector, *nodes, at=start + timedelta(seconds=tick * interval_seconds))


class ClusterNode:
    """One crawler node's failure-detection and ownership stack.

    Assembled the way :class:`~crawler.bootstrap.CompositionRoot` assembles
    it, and in particular with **one ring instance** shared by the resolver,
    the ownership service, the rebuilder, and the router. That sharing is the
    mechanism the whole milestone rests on: rebuilding the ring changes what
    the router decides, with nothing telling the router anything.
    """

    __slots__ = (
        "clock",
        "coordinator",
        "detector",
        "frontier",
        "monitor",
        "node_id",
        "ownership",
        "publisher",
        "rebuilder",
        "resolver",
        "ring",
        "router",
        "scheduler",
    )

    def __init__(
        self,
        node: str,
        store: SharedStore,
        *,
        clock: FakeClock | None = None,
        policy: FailurePolicy | None = None,
        domains: Sequence[DomainName] = (),
        virtual_nodes: int = 128,
    ) -> None:
        self.node_id = NodeID(node)
        self.clock = clock if clock is not None else FakeClock()

        self.ring = ConsistentHashRing(virtual_nodes_per_node=virtual_nodes)
        self.resolver = HashRingOwnershipResolver(self.ring)
        self.ownership = OwnershipService(self.ring, self.resolver)

        self.frontier = LocalFrontier(
            FrontierConfig(max_size=1000, aging_interval_cycles=100), clock=self.clock
        )
        rate = RateLimiterConfig(
            default_requests_per_second=1000.0, burst_capacity=1000, dispatch_lookahead=8
        )
        self.scheduler = SchedulerService(
            self.frontier,
            PolitenessController(rate, clock=self.clock, rate_policy=ConstantRatePolicy(1000.0)),
            lookahead=8,
        )
        self.router = RoutingService(self.resolver, self.scheduler, self.node_id, clock=self.clock)

        self.publisher = HeartbeatPublisher(store, self.node_id, version="1.2.3", clock=self.clock)
        self.monitor = MembershipMonitor(store, clock=self.clock)
        self.detector = FailureDetector(
            policy if policy is not None else a_policy(clock=self.clock), clock=self.clock
        )
        self.rebuilder = OwnershipRebuilder(self.ownership, self.node_id, clock=self.clock)
        self.coordinator = RecoveryCoordinator(
            self.monitor,
            self.detector,
            self.rebuilder,
            domains=lambda: domains,
        )

    async def publish(self) -> None:
        """Announce this node."""
        await self.publisher.publish()

    async def recover(self) -> RecoveryCycle:
        """Run one observe → detect → rebuild cycle."""
        return await self.coordinator.run_once()

    def owner_of(self, domain: str) -> NodeID:
        """Return who this node believes owns ``domain``."""
        return self.ownership.owner_for(DomainName(domain))

    def ring_nodes(self) -> tuple[str, ...]:
        """Return ring membership as plain strings, in identifier order."""
        return tuple(node.value for node in self.ring.nodes())


async def run_cluster(
    nodes: Iterable[ClusterNode],
    *,
    publishing: Iterable[ClusterNode] | None = None,
    advance_seconds: float = 5.0,
) -> None:
    """Advance the timeline one interval, publish, then observe.

    The three steps are in the order a real interval performs them, and each
    matters:

    **Time advances first, for every node together.** Eviction has a
    wall-clock floor as well as an observation count, so a cluster whose
    clocks never moved could never evict anything — and, more importantly,
    the nodes share one timeline. Advancing them separately would have one
    node's heartbeat look stale to another purely because the test walked the
    list in that order.

    **Publishing happens for the whole cluster before anything observes.**
    Interleaving would have the first observer read a store the later nodes
    had not yet written to, and every test would be measuring that ordering
    rather than the behaviour it meant to.

    Args:
        nodes: Every node in the cluster; all of them observe.
        publishing: The subset still announcing itself. Omitting it means all
            of them. Passing a subset is how a node goes quiet — it simply
            stops publishing, which is exactly what a failed node does.
        advance_seconds: How far the shared timeline moves this interval.
    """
    members = tuple(nodes)
    announcing = members if publishing is None else tuple(publishing)
    for node in members:
        node.clock.advance(advance_seconds)
    for node in announcing:
        await node.publish()
    for node in members:
        await node.recover()


def sample_domains(count: int) -> tuple[DomainName, ...]:
    """Return ``count`` distinct domains, for measuring reassignment."""
    return tuple(DomainName(f"site-{index:05d}.example.com") for index in range(count))
