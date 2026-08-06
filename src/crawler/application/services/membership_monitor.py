"""The :class:`MembershipMonitor`."""

import time
from datetime import datetime

from crawler.core.clock import Clock, system_clock
from crawler.core.events import (
    DomainEvent,
    MembershipObserved,
    NodeAppeared,
    NodeDisappeared,
)
from crawler.core.interfaces import EventPublisher, HeartbeatRepository
from crawler.core.logging import get_logger
from crawler.core.models import MembershipDiff, MembershipSnapshot
from crawler.core.value_objects import NodeID

_logger = get_logger(__name__)


class MembershipMonitor:
    """Watches the cluster and records what it saw. Nothing else.

    Each observation loads every unexpired heartbeat, freezes it into a
    :class:`MembershipSnapshot`, and compares that against the previous
    snapshot to see which nodes appeared and which went missing. That is the
    entire behaviour.

    **What it deliberately does not do.** It applies no timeout, marks
    nothing ``DEAD``, reassigns no ownership, and forms no view about whether
    a missing node has failed. A node absent from an observation might have
    shut down cleanly, be mid-redeploy, have been briefly slow enough for its
    heartbeat to lapse, or have been missed because the store hiccuped. Those
    need different responses, and choosing between them is failure detection.

    **Why observation and detection are separate at all.** Detection is
    policy: how long an absence must persist, how many observations must
    agree, whether a single node's opinion is enough to act on. Policy is the
    part that gets tuned, argued about, and changed — and every change to it
    would otherwise be a change to the code that reads the store. Keeping
    observation underneath means detection can be replaced wholesale without
    touching how the cluster is read, and means the facts a future detector
    consumes are already recorded, already timestamped, and already tested.

    The immediate payoff is that observation is safe. Nothing here can take a
    node out of service, so it can run from the first commit of the cluster's
    life, and its output is a factual record whatever policy later reads it.
    """

    def __init__(
        self,
        repository: HeartbeatRepository,
        *,
        clock: Clock | None = None,
        events: EventPublisher | None = None,
    ) -> None:
        """Initialise the monitor.

        Args:
            repository: Where heartbeats are read from. The store expires
                them on its own, so "unexpired" is the store's judgement
                about key lifetime, not a liveness decision taken here.
            events: Where this service's events are published, or ``None``
                to leave them as log records only.
            clock: Source of the observation timestamp; injectable so tests
                assert exact ages and instants.
        """
        self._repository = repository
        self._clock = clock if clock is not None else system_clock
        self._latest: MembershipSnapshot | None = None
        self._latest_diff: MembershipDiff | None = None
        self._events = events

    def _publish(self, event: DomainEvent) -> None:
        """Publish ``event``, if anything is listening."""
        if self._events is not None:
            self._events.publish(event)

    @property
    def latest(self) -> MembershipSnapshot | None:
        """The most recent snapshot, or ``None`` before the first observation."""
        return self._latest

    @property
    def latest_diff(self) -> MembershipDiff | None:
        """What changed at the most recent observation, or ``None`` before it.

        Computed once per observation and handed out rather than recomputed:
        a status surface, a metrics exporter, and a future failure detector
        all want the same answer, and each re-deriving it would be three
        copies of one comparison. The diff interprets nothing — see
        :class:`~crawler.core.models.MembershipDiff` for why comparing and
        judging are deliberately different jobs.
        """
        return self._latest_diff

    async def observe(self) -> MembershipSnapshot:
        """Take one observation of the cluster and return it.

        Emits :class:`NodeAppeared` and :class:`NodeDisappeared` for the
        difference against the previous observation, and
        :class:`MembershipObserved` for the observation itself — the latter
        every time, changed or not, because "the cluster is unchanged" and
        "nobody looked" are different facts and only one of them is fine.

        Raises:
            PersistenceError: If the heartbeats could not be read. The
                previous snapshot is left in place: a failed read says
                nothing about the cluster, and replacing a real observation
                with an empty one would manufacture a cluster-wide
                disappearance out of a store timeout.
        """
        # Monotonic, so a wall-clock adjustment mid-scan cannot report a
        # negative latency.
        started = time.perf_counter()
        heartbeats = await self._repository.latest_for_all()
        elapsed = time.perf_counter() - started

        snapshot = MembershipSnapshot.of(heartbeats, observed_at=self._clock())
        diff = MembershipDiff.between(self._latest, snapshot)
        self._report_changes(diff)
        self._report_observation(snapshot, elapsed)
        self._latest = snapshot
        self._latest_diff = diff
        return snapshot

    def _report_changes(self, diff: MembershipDiff) -> None:
        """Record which nodes entered and left the observation.

        Reads the diff rather than re-comparing the snapshots, so the events
        and :attr:`latest_diff` can never disagree about what changed.

        Status changes are carried by the diff but deliberately not logged
        here: what a change of declared status *means* is a judgement, and
        this layer makes none. A future failure detector reads them from the
        diff.
        """
        snapshot = diff.current_snapshot
        for node_id in diff.added_nodes:
            self._report_appearance(node_id, snapshot, first=diff.is_first_observation)
        for node_id in diff.removed_nodes:
            self._report_disappearance(node_id, snapshot, diff.previous_snapshot)

    def _report_appearance(
        self, node_id: NodeID, snapshot: MembershipSnapshot, *, first: bool
    ) -> None:
        """Record that a node is present that was not seen before."""
        heartbeat = snapshot.heartbeat_for(node_id)
        if heartbeat is None:  # pragma: no cover - the node came from this snapshot
            return
        event = NodeAppeared(
            node_id=node_id,
            first_seen_at=heartbeat.sent_at,
            status=heartbeat.status,
            cluster_size=snapshot.cluster_size,
        )
        self._publish(event)
        _logger.info(
            "node appeared",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "node_id": node_id.value,
                "status": heartbeat.status.value,
                "version": heartbeat.version,
                "cluster_size": snapshot.cluster_size,
                # A first observation has no earlier state to compare with,
                # so every node in it appears. Saying so keeps a startup
                # burst from reading as a wave of nodes joining.
                "first_observation": first,
            },
        )

    def _report_disappearance(
        self,
        node_id: NodeID,
        snapshot: MembershipSnapshot,
        previous: MembershipSnapshot | None,
    ) -> None:
        """Record that a node seen last time is missing from this observation.

        Missing, not failed. Logged at INFO rather than WARNING for exactly
        that reason: a clean shutdown produces this, and an operator reading
        a warning would reasonably conclude something had gone wrong.
        """
        last = previous.heartbeat_for(node_id) if previous is not None else None
        if last is None:  # pragma: no cover - the node came from `previous`
            return
        event = NodeDisappeared(
            node_id=node_id,
            last_seen_at=last.sent_at,
            last_status=last.status,
            cluster_size=snapshot.cluster_size,
        )
        self._publish(event)
        _logger.info(
            "node missing from latest observation",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "node_id": node_id.value,
                "last_seen_at": last.sent_at.isoformat(),
                "last_status": last.status.value,
                "seconds_since_last_seen": round(
                    (snapshot.observed_at - last.sent_at).total_seconds(), 3
                ),
                "cluster_size": snapshot.cluster_size,
                # Stated in the record itself, so nothing downstream reads
                # this line as a failure report.
                "interpretation": "absent from this observation; not a failure verdict",
            },
        )

    def _report_observation(self, snapshot: MembershipSnapshot, elapsed: float) -> None:
        """Record the observation itself."""
        event = MembershipObserved(snapshot=snapshot, latency_seconds=elapsed)
        self._publish(event)
        _logger.info(
            "membership observed",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "cluster_size": snapshot.cluster_size,
                "nodes": [node.value for node in snapshot.active_nodes],
                "oldest_heartbeat_age_seconds": _rounded(snapshot.oldest_heartbeat_age_seconds),
                "oldest_heartbeat": _stamp(snapshot.oldest_heartbeat),
                "newest_heartbeat": _stamp(snapshot.newest_heartbeat),
                "scan_latency_ms": round(elapsed * 1000, 3),
            },
        )


def _stamp(moment: datetime | None) -> str | None:
    """Return an ISO-8601 rendering of a timestamp, or ``None``."""
    return None if moment is None else moment.isoformat()


def _rounded(seconds: float | None) -> float | None:
    """Return ``seconds`` rounded for logging, preserving ``None``."""
    return None if seconds is None else round(seconds, 3)
