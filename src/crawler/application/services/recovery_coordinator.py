"""The :class:`RecoveryCoordinator` — one pass of observe, judge, rebuild."""

import logging
import time
from collections.abc import Callable, Iterable
from typing import final

from crawler.application.services.failure_detector import FailureDetector
from crawler.application.services.membership_monitor import MembershipMonitor
from crawler.application.services.ownership_rebuilder import OwnershipRebuilder
from crawler.core.logging import get_logger
from crawler.core.models import ClusterHealth, FailureReport, RecoveryCycle
from crawler.core.value_objects import DomainName

_logger = get_logger(__name__)

#: Supplies the domains a rebuild should measure reassignment over. A
#: callable rather than a fixed collection because the set changes as the
#: crawl proceeds, and the coordinator must not cache a stale copy of it.
type DomainSource = Callable[[], Iterable[DomainName]]


@final
class RecoveryCoordinator:
    """Runs the recovery loop's body: observe, judge, rebuild if warranted.

    Three collaborators, in a fixed order, and no logic of its own beyond
    that order::

        MembershipMonitor.observe()      what the cluster looked like
                 ↓
        FailureDetector.evaluate()       what that means
                 ↓
        OwnershipRebuilder.rebuild()     what follows from it
                 ↓
        (routing changes by itself)

    The last step is not a call. :class:`~crawler.application.services.RoutingService`
    resolves ownership through the same ring object the rebuilder mutates, so
    a rebuild changes routing decisions the moment it completes, without
    routing being told and without the coordinator naming it. That is the
    payoff of ownership being computed rather than stored — there is nothing
    to notify, invalidate, or keep in step.

    **Why this drives observation rather than reading it.** A detector
    counting consecutive observations needs each observation to be counted
    exactly once. If the coordinator polled ``monitor.latest`` on its own
    schedule, a loop running faster than observation would count one
    observation several times and reach a verdict early, while one running
    slower would miss observations and reach it late. Owning the call makes
    "consecutive observations" mean what it says. The composition root
    therefore runs *this* on the membership loop, in place of running the
    monitor directly.

    **No crawler logic.** The coordinator does not fetch, parse, schedule,
    dispatch, or forward, and it holds no reference to anything that does.
    The one place a crawl-shaped fact could have leaked in — which domains to
    measure reassignment over — is supplied as a callable by whoever wires
    it, so the coordinator asks for domains without knowing where a domain
    comes from.
    """

    __slots__ = (
        "_cycles",
        "_detector",
        "_domains",
        "_health",
        "_latest",
        "_membership_generation",
        "_monitor",
        "_rebuilder",
        "_ring_generation",
    )

    def __init__(
        self,
        monitor: MembershipMonitor,
        detector: FailureDetector,
        rebuilder: OwnershipRebuilder,
        *,
        domains: DomainSource | None = None,
    ) -> None:
        """Initialise the coordinator.

        Args:
            monitor: Takes the observation. Driven here so each observation
                is counted once by the detector.
            detector: Reaches the verdict.
            rebuilder: Applies it to the ring.
            domains: Supplies the domains a rebuild measures reassignment
                over. Defaults to supplying none, in which case a rebuild
                reports zero domains *examined* — which is not the same as
                reporting that nothing moved, and the result keeps the two
                distinguishable.
        """
        self._monitor = monitor
        self._detector = detector
        self._rebuilder = rebuilder
        self._domains: DomainSource = domains if domains is not None else _no_domains
        self._latest: RecoveryCycle | None = None
        self._cycles = 0
        # The two generations count changes *across* cycles, so they live
        # here rather than on any single report or rebuild — neither of which
        # can see the sequence it belongs to.
        self._health: ClusterHealth | None = None
        self._membership_generation = 0
        self._ring_generation = 0

    @property
    def latest(self) -> RecoveryCycle | None:
        """The most recent cycle, or ``None`` before the first one ran."""
        return self._latest

    @property
    def health(self) -> ClusterHealth | None:
        """The cluster's state as of the last cycle, or ``None`` before one ran.

        A read model, refreshed after every cycle and consulted by nothing in
        this milestone. It exists so that a status surface asking "what is
        the cluster doing?" has one object to ask, rather than having to
        reach through a verdict to get at a node list.

        ``None`` before the first cycle is the honest answer, and is not the
        same as an empty cluster: "nothing has been observed" and "no nodes
        were observed" are different facts, and only the second is a view.
        """
        return self._health

    @property
    def cycles(self) -> int:
        """How many cycles have completed."""
        return self._cycles

    @property
    def enabled(self) -> bool:
        """Whether verdicts are acted on, as opposed to merely recorded."""
        return self._detector.policy.enabled

    async def run_once(self) -> RecoveryCycle:
        """Run one full cycle and return what it concluded and did.

        Raises:
            PersistenceError: If the observation could not be read. Allowed
                to propagate: the scheduler treats a failed tick as ordinary
                and retries at the next interval, and the monitor has already
                left the previous snapshot in place, so nothing has been
                concluded from a read that did not happen. Swallowing it here
                would hide a store outage behind a loop that looks healthy.
        """
        # Monotonic: a wall-clock adjustment mid-cycle must not be able to
        # report a negative recovery latency.
        started = time.perf_counter()
        self._cycles += 1

        snapshot = await self._monitor.observe()
        report = self._detector.evaluate(snapshot, self._monitor.latest_diff)
        rebuild = None
        if self.enabled:
            rebuild = self._rebuilder.rebuild(
                self._detector.participating_nodes(), domains=self._domains()
            )

        cycle = RecoveryCycle(
            report=report,
            rebuild=rebuild,
            duration_seconds=time.perf_counter() - started,
        )
        self._report(cycle)
        self._health = self._project(cycle)
        self._latest = cycle
        return cycle

    def _project(self, cycle: RecoveryCycle) -> ClusterHealth:
        """Return the read-model view of ``cycle``, advancing the generations.

        Projection only: every value here is already decided by the time this
        runs, and nothing it computes is consulted by the cycle that produced
        it. Running it after :meth:`_report` rather than before makes that
        ordering explicit — the log record is written from the authorities,
        not from the projection.

        **The ring generation counts rebuilds that changed something.** A
        rebuild that found the ring already correct is not a new ring, and
        the overwhelming majority of cycles on a healthy cluster are exactly
        that. It stays at zero on a node that has never had to change its
        ring, and permanently at zero when detection is disabled — which is
        accurate, since such a node never rebuilds at all.

        **The membership generation counts distinct views.** It is advanced
        by comparing the projected node lists against the previous view
        rather than by reading the report's transitions. The two agree today,
        because a bucket can only change through a transition — but the
        comparison is the definition and the transitions are an
        implementation of it, and pinning the generation to the definition
        means a future change to how transitions are recorded cannot silently
        make two different views share a generation.
        """
        if cycle.rebuild is not None and cycle.rebuild.changed:
            self._ring_generation += 1
        if _membership_moved(cycle.report, self._health):
            self._membership_generation += 1
        return ClusterHealth.of(
            cycle.report,
            membership_generation=self._membership_generation,
            ring_generation=self._ring_generation,
        )

    def _report(self, cycle: RecoveryCycle) -> None:
        """Record the cycle.

        At INFO when something happened and DEBUG otherwise, for the same
        reason the detector makes that distinction: a healthy cluster runs
        this loop forever, and a line per tick would bury the ones that
        matter. And, as there, the payload is assembled only if a handler
        will take it — on a large cluster the quiet path is the common one.
        """
        report = cycle.report
        rebuild = cycle.rebuild
        interesting = report.has_transitions or cycle.rebuilt or cycle.cluster_recovered
        if not interesting and not _logger.isEnabledFor(logging.DEBUG):
            return
        extra = {
            "cycle": self._cycles,
            "enabled": self.enabled,
            "cluster_size": report.cluster_size,
            "healthy_nodes": [node.value for node in report.healthy_nodes],
            "suspected_nodes": [node.value for node in report.suspected_nodes],
            "unavailable_nodes": [node.value for node in report.unavailable_nodes],
            "healthy_count": len(report.healthy_nodes),
            "suspected_count": len(report.suspected_nodes),
            "unavailable_count": len(report.unavailable_nodes),
            "transitions": len(report.transitions),
            "ring_changed": cycle.rebuilt,
            "ring_size": None if rebuild is None else rebuild.cluster_size,
            "domains_examined": 0 if rebuild is None else rebuild.domains_examined,
            "domains_reassigned": cycle.domains_reassigned,
            "rebuild_skipped": None if rebuild is None else rebuild.skipped_reason,
            # The figure the milestone is judged on: how long from taking an
            # observation to the ring reflecting it.
            "recovery_duration_ms": round(cycle.duration_seconds * 1000, 3),
            "cluster_recovered": cycle.cluster_recovered,
        }
        if interesting:
            _logger.info("recovery cycle completed", extra=extra)
        else:
            _logger.debug("recovery cycle completed", extra=extra)

    def __repr__(self) -> str:
        return f"RecoveryCoordinator(cycles={self._cycles}, enabled={self.enabled})"


def _membership_moved(report: FailureReport, previous: ClusterHealth | None) -> bool:
    """Return whether ``report`` describes different membership than ``previous``.

    No previous view counts as moved: "nothing has been observed" and "these
    nodes were observed" are different answers, so the first view is always a
    new generation.

    Recovered nodes are folded in with the healthy ones, matching what the
    projection itself does — otherwise a node settling from ``RECOVERED`` to
    ``HEALTHY`` would advance the generation without any health view having
    changed.
    """
    if previous is None:
        return True
    return (
        {*report.healthy_nodes, *report.recovered_nodes} != set(previous.healthy_nodes)
        or set(report.suspected_nodes) != set(previous.suspected_nodes)
        or set(report.unavailable_nodes) != set(previous.unavailable_nodes)
    )


def _no_domains() -> tuple[DomainName, ...]:
    """Return no domains, the default reassignment-measurement source."""
    return ()
