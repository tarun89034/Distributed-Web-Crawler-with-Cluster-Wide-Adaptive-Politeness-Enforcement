"""The :class:`FailureDetector` — where observation becomes verdict."""

import logging
from datetime import datetime
from typing import final

from crawler.application.services.failure_policy import FailurePolicy
from crawler.core.clock import Clock, system_clock
from crawler.core.domain import FailureState
from crawler.core.events import (
    ClusterRecovered,
    DomainEvent,
    NodeRecovered,
    NodeSuspected,
    NodeUnavailable,
)
from crawler.core.interfaces import EventPublisher
from crawler.core.logging import get_logger
from crawler.core.models import (
    FailureReport,
    FailureTransition,
    MembershipDiff,
    MembershipSnapshot,
    NodeFailureRecord,
)
from crawler.core.value_objects import NodeID

_logger = get_logger(__name__)


@final
class FailureDetector:
    """Turns a stream of observations into conclusions about availability.

    This is the component milestone 10 deliberately did not build, and it
    consumes exactly what that milestone deliberately produced: a
    :class:`MembershipSnapshot` per observation and the
    :class:`MembershipDiff` computed alongside it. Nothing about the
    publisher, the monitor, the scheduler, or the snapshot had to change to
    add it — which was the point of drawing the line where it was drawn.

    **What it adds to observation is history and a threshold.** A snapshot
    knows who was there once; the detector keeps, per node, how many
    consecutive observations agree, and asks the policy what that run of
    agreement means. Everything tunable lives in
    :class:`FailurePolicy`; everything remembered lives here. The split is
    what lets the policy be tested as a table and the detector be tested as a
    sequence.

    **What it still does not do.** It does not touch the ring, remove a node,
    or move a domain. It reaches a conclusion and records it; acting on the
    conclusion is :class:`~crawler.application.services.RecoveryCoordinator`'s
    job, through
    :class:`~crawler.application.services.OwnershipRebuilder`. The same
    separation as before, one layer up: deciding and doing are different, and
    a detector that also rebuilt rings could not be run in the observe-only
    mode a new cluster wants.

    Evaluation runs whether or not
    :attr:`~crawler.core.config.FailureDetectionConfig.enabled` is set. The
    flag governs whether verdicts are *acted on*, and a deployment bringing a
    cluster up wants to read the conclusions for a while before letting them
    change anything.
    """

    __slots__ = (
        "_clock",
        "_degraded_observations",
        "_degraded_since",
        "_events",
        "_latest",
        "_observations",
        "_policy",
        "_records",
    )

    def __init__(
        self,
        policy: FailurePolicy,
        *,
        clock: Clock | None = None,
        events: EventPublisher | None = None,
    ) -> None:
        """Initialise the detector.

        Args:
            policy: Supplies every threshold. The detector holds none.
            clock: Source of the current time, for the rare read that is not
                tied to an observation. Observation-derived timestamps come
                from the snapshot instead, so a report is stamped with the
                instant it describes rather than the instant it was built.
            events: Where this service's events are published, or ``None``
                to leave them as log records only.
        """
        self._policy = policy
        self._clock = clock if clock is not None else system_clock
        self._events = events
        self._records: dict[NodeID, NodeFailureRecord] = {}
        self._latest: FailureReport | None = None
        self._observations = 0
        self._degraded_since: datetime | None = None
        self._degraded_observations = 0

    def _publish(self, event: DomainEvent) -> None:
        """Publish ``event``, if anything is listening."""
        if self._events is not None:
            self._events.publish(event)

    @property
    def policy(self) -> FailurePolicy:
        """The policy supplying this detector's thresholds."""
        return self._policy

    @property
    def latest(self) -> FailureReport | None:
        """The most recent report, or ``None`` before the first evaluation."""
        return self._latest

    @property
    def observations(self) -> int:
        """How many observations this detector has evaluated."""
        return self._observations

    @property
    def is_degraded(self) -> bool:
        """Whether some tracked node is currently suspected or unavailable."""
        return self._degraded_since is not None

    def participating_nodes(self) -> tuple[NodeID, ...]:
        """Return the nodes that should currently hold domains.

        The detector's answer to the only question the ring actually needs
        answered. Which states qualify is the policy's decision, so a
        deployment that keeps suspected nodes and one that drops them differ
        here and nowhere else.

        Empty before the first evaluation — the detector has no opinion about
        a cluster it has not yet observed, and saying "no nodes participate"
        would be a very different and very wrong claim. What the rebuilder
        does with an empty answer is deliberately its own decision.
        """
        return tuple(
            node
            for node, record in sorted(self._records.items(), key=_by_node)
            if self._policy.participates_in_ring(record.state)
        )

    def state_of(self, node_id: NodeID) -> FailureState | None:
        """Return ``node_id``'s concluded state, or ``None`` if untracked."""
        record = self._records.get(node_id)
        return None if record is None else record.state

    def evaluate(
        self,
        snapshot: MembershipSnapshot,
        diff: MembershipDiff | None = None,
    ) -> FailureReport:
        """Judge one observation and return the resulting report.

        Synchronous, and deliberately so. Every input is already in memory —
        a snapshot that was read once and a run of counts held here — and the
        judgement is arithmetic over them. Making it ``async`` would suggest
        it touches something, and the one thing a detector must never do on
        the path to evicting a node is take a second dependency on the store
        whose silence it is interpreting.

        Args:
            snapshot: The observation to judge. Its ``observed_at`` stamps
                every timestamp in the report, so the verdict and the fact it
                rests on carry the same instant.
            diff: What the monitor reported as having moved, if available. The
                detector's own history is authoritative — it must be, since
                the diff compares only the last two observations and a
                threshold spans more — so the diff is used for context rather
                than for the decision: ``is_first_observation`` keeps a
                startup burst from reading as a wave of change, and the
                added/removed lists are carried into the log record so a
                failure line and a membership line can be read against each
                other.

        Returns:
            The report. Also retained as :attr:`latest`.
        """
        self._observations += 1
        first = diff.is_first_observation if diff is not None else self._observations == 1
        observed_at = snapshot.observed_at

        transitions: list[FailureTransition] = []
        updated: dict[NodeID, NodeFailureRecord] = {}
        for node_id in self._nodes_to_judge(snapshot):
            record, transition = self._judge(node_id, snapshot, observed_at)
            updated[node_id] = record
            if transition is not None:
                transitions.append(transition)
        self._records = updated

        recovered, degraded_for = self._track_cluster_health(updated, observed_at)
        report = FailureReport(
            observed_at=observed_at,
            records=dict(updated),
            transitions=tuple(transitions),
            first_observation=first,
            cluster_recovered=recovered,
            degraded_for_seconds=degraded_for,
        )
        self._report_transitions(report)
        if recovered:
            self._report_cluster_recovery(report, degraded_for)
        self._report_evaluation(report, diff)
        self._latest = report
        return report

    def _nodes_to_judge(self, snapshot: MembershipSnapshot) -> tuple[NodeID, ...]:
        """Return every node this observation has an opinion about.

        The union of what was observed and what is already tracked. Tracked
        nodes must stay in the set even once they are concluded unavailable:
        dropping them would make a returning node indistinguishable from one
        joining for the first time, and recovery would never be reported.
        """
        return tuple(sorted({*self._records, *snapshot.active_nodes}, key=_by_value))

    def _judge(
        self,
        node_id: NodeID,
        snapshot: MembershipSnapshot,
        observed_at: datetime,
    ) -> tuple[NodeFailureRecord, FailureTransition | None]:
        """Return ``node_id``'s new record, and the transition if it moved."""
        previous = self._records.get(node_id)
        present = self._policy.is_present(snapshot, node_id)
        missed = 0 if present else (previous.missed_observations + 1 if previous else 1)
        seen = (previous.seen_observations + 1 if previous else 1) if present else 0

        previous_state = previous.state if previous is not None else None
        absent_for = _absence_seconds(previous, observed_at)
        state = self._policy.next_state(
            previous_state,
            present=present,
            missed_observations=missed,
            absent_for_seconds=absent_for,
        )

        heartbeat = snapshot.heartbeat_for(node_id)
        record = NodeFailureRecord(
            node_id=node_id,
            state=state,
            missed_observations=missed,
            seen_observations=seen,
            # Taken from the heartbeat whenever one was observed at all, even
            # a stale one: when the node last published is a fact, and it is
            # exactly the fact needed to explain why a present node was
            # nonetheless judged absent.
            last_seen_at=(
                heartbeat.sent_at
                if heartbeat is not None
                else (previous.last_seen_at if previous is not None else None)
            ),
            state_since=(
                observed_at
                if previous is None or previous.state is not state
                else previous.state_since
            ),
            heartbeat_age_seconds=snapshot.age_of(node_id),
        )
        if previous is not None and previous.state is state:
            return record, None
        reason = (
            self._policy.describe_presence(previous_state)
            if present
            else self._policy.describe_absence(missed, state, absent_for_seconds=absent_for)
        )
        transition = FailureTransition(
            node_id=node_id,
            previous=previous_state,
            current=state,
            at=observed_at,
            reason=reason,
            held_for_seconds=(
                0.0 if previous is None else previous.age_of_state_seconds(observed_at)
            ),
        )
        return record, transition

    def _track_cluster_health(
        self,
        records: dict[NodeID, NodeFailureRecord],
        observed_at: datetime,
    ) -> tuple[bool, float | None]:
        """Update the degraded-period bookkeeping and report a recovery edge.

        Returns:
            Whether this observation ended a degraded period, and how long
            that period lasted.
        """
        degraded = any(record.is_degraded for record in records.values())
        if degraded:
            if self._degraded_since is None:
                self._degraded_since = observed_at
                self._degraded_observations = 1
            else:
                self._degraded_observations += 1
            return False, None
        if self._degraded_since is None:
            return False, None
        duration = (observed_at - self._degraded_since).total_seconds()
        self._degraded_since = None
        return True, duration

    def _report_transitions(self, report: FailureReport) -> None:
        """Emit an event and a log record for each state change."""
        for transition in report.transitions:
            record = report.records[transition.node_id]
            if transition.current is FailureState.SUSPECTED:
                self._report_suspicion(transition, record, report)
            elif transition.current is FailureState.UNAVAILABLE:
                self._report_unavailability(transition, record, report)
            elif transition.current is FailureState.RECOVERED:
                self._report_recovery(transition, record, report)
            # A move to HEALTHY needs no event of its own: it is either a
            # node first observed — which the membership layer already
            # reported as NodeAppeared — or the settling of a RECOVERED node,
            # which NodeRecovered announced one observation ago.

    def _report_suspicion(
        self,
        transition: FailureTransition,
        record: NodeFailureRecord,
        report: FailureReport,
    ) -> None:
        """Record that a node has been absent long enough to be suspected."""
        event = NodeSuspected(
            node_id=record.node_id,
            missed_observations=record.missed_observations,
            threshold=self._policy.suspect_threshold,
            cluster_size=report.cluster_size,
            last_seen_at=record.last_seen_at,
        )
        self._publish(event)
        # WARNING, not ERROR: a rolling deploy produces this on a cluster
        # that is working perfectly. It is worth an operator's attention and
        # is not yet evidence of anything being wrong.
        _logger.warning(
            "node suspected",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "node_id": record.node_id.value,
                "previous_state": _state_name(transition.previous),
                "missed_observations": record.missed_observations,
                "threshold": self._policy.suspect_threshold,
                "last_seen_at": _stamp(record.last_seen_at),
                "reason": transition.reason,
                "keeps_domains": self._policy.participates_in_ring(FailureState.SUSPECTED),
                **_cluster_extra(report),
            },
        )

    def _report_unavailability(
        self,
        transition: FailureTransition,
        record: NodeFailureRecord,
        report: FailureReport,
    ) -> None:
        """Record that the cluster has stopped waiting for a node."""
        suspected_for = (
            transition.held_for_seconds if transition.previous is FailureState.SUSPECTED else 0.0
        )
        event = NodeUnavailable(
            node_id=record.node_id,
            missed_observations=record.missed_observations,
            threshold=self._policy.unavailable_threshold,
            suspected_for_seconds=suspected_for,
            cluster_size=report.cluster_size,
            last_seen_at=record.last_seen_at,
        )
        self._publish(event)
        _logger.warning(
            "node unavailable",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "node_id": record.node_id.value,
                "previous_state": _state_name(transition.previous),
                "missed_observations": record.missed_observations,
                "threshold": self._policy.unavailable_threshold,
                "last_seen_at": _stamp(record.last_seen_at),
                "reason": transition.reason,
                # Stated in the record so nothing downstream over-reads it. A
                # partition looks exactly like a failure from one side, and
                # this observer cannot tell which it is looking at.
                "interpretation": (
                    "not observed by this node for the configured run of observations; "
                    "the node may be healthy and unreachable"
                ),
                **_cluster_extra(report),
            },
        )

    def _report_recovery(
        self,
        transition: FailureTransition,
        record: NodeFailureRecord,
        report: FailureReport,
    ) -> None:
        """Record that a degraded node is publishing again."""
        previous = transition.previous
        event = NodeRecovered(
            node_id=record.node_id,
            # A RECOVERED state is only ever entered from a degraded one, so
            # the previous state is never None here; the fallback keeps the
            # event constructible rather than asserting.
            previous_state=previous if previous is not None else FailureState.SUSPECTED,
            unavailable_for_seconds=transition.held_for_seconds,
            cluster_size=report.cluster_size,
        )
        self._publish(event)
        _logger.info(
            "node recovered",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "node_id": record.node_id.value,
                "previous_state": _state_name(previous),
                "unavailable_for_seconds": round(event.unavailable_for_seconds, 3),
                "heartbeat_age_seconds": _rounded(record.heartbeat_age_seconds),
                "reason": transition.reason,
                **_cluster_extra(report),
            },
        )

    def _report_cluster_recovery(self, report: FailureReport, degraded_for: float | None) -> None:
        """Record that no tracked node is degraded any more."""
        event = ClusterRecovered(
            cluster_size=report.cluster_size,
            healthy_nodes=tuple(report.known_nodes),
            degraded_for_seconds=degraded_for if degraded_for is not None else 0.0,
            observations_degraded=self._degraded_observations,
        )
        self._publish(event)
        _logger.info(
            "cluster recovered",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "degraded_for_seconds": round(event.degraded_for_seconds, 3),
                "observations_degraded": self._degraded_observations,
                **_cluster_extra(report),
            },
        )
        self._degraded_observations = 0

    def _report_evaluation(self, report: FailureReport, diff: MembershipDiff | None) -> None:
        """Record the evaluation itself.

        At INFO when a conclusion moved and DEBUG otherwise. A healthy
        cluster evaluates on every tick forever, and a line per tick at INFO
        would bury the transitions that matter in the noise of everything
        being fine.

        The payload is assembled only if something will actually receive it.
        Building it walks every record several times, and on a large cluster
        the unchanged case is by far the most common one — so composing a
        DEBUG record that no handler wants would make the cheap path the
        expensive one.
        """
        if not report.has_transitions and not _logger.isEnabledFor(logging.DEBUG):
            return
        extra = {
            "observations": self._observations,
            "first_observation": report.first_observation,
            "transitions": len(report.transitions),
            "membership_added": (
                [node.value for node in diff.added_nodes] if diff is not None else None
            ),
            "membership_removed": (
                [node.value for node in diff.removed_nodes] if diff is not None else None
            ),
            **_cluster_extra(report),
        }
        if report.has_transitions:
            _logger.info("failure detection updated", extra=extra)
        else:
            _logger.debug("failure detection unchanged", extra=extra)

    def __repr__(self) -> str:
        return (
            f"FailureDetector(observations={self._observations}, "
            f"tracked={len(self._records)}, degraded={self.is_degraded})"
        )


def _cluster_extra(report: FailureReport) -> dict[str, object]:
    """Return the cluster-shaped fields every failure log record carries.

    One helper rather than repeated literals, so a status surface reading
    these records finds the same key names on every line whatever produced
    it — which is the difference between structured logs and logs that
    happen to be JSON.
    """
    return {
        "cluster_size": report.cluster_size,
        "healthy_count": len(report.healthy_nodes),
        "suspected_count": len(report.suspected_nodes),
        "unavailable_count": len(report.unavailable_nodes),
        "recovered_count": len(report.recovered_nodes),
        "healthy_nodes": [node.value for node in report.healthy_nodes],
        "suspected_nodes": [node.value for node in report.suspected_nodes],
        "unavailable_nodes": [node.value for node in report.unavailable_nodes],
    }


def _absence_seconds(previous: NodeFailureRecord | None, observed_at: datetime) -> float:
    """Return how long since the node's last observed heartbeat.

    Measured from the heartbeat the node actually published, not from when
    this detector first noticed it missing, so a detector that started up
    mid-outage does not restart the clock on an absence already in progress.

    Zero for a node with no observed heartbeat, which is the conservative
    answer: it holds the wall-clock floor closed rather than opening it on
    the strength of a timestamp nobody has.
    """
    if previous is None or previous.last_seen_at is None:
        return 0.0
    return max(0.0, (observed_at - previous.last_seen_at).total_seconds())


def _state_name(state: FailureState | None) -> str | None:
    """Return a state's log rendering, preserving ``None``."""
    return None if state is None else state.value


def _stamp(moment: datetime | None) -> str | None:
    """Return an ISO-8601 rendering of a timestamp, or ``None``."""
    return None if moment is None else moment.isoformat()


def _rounded(seconds: float | None) -> float | None:
    """Return ``seconds`` rounded for logging, preserving ``None``."""
    return None if seconds is None else round(seconds, 3)


def _by_value(node_id: NodeID) -> str:
    """Sort key giving reports a deterministic node order."""
    return node_id.value


def _by_node(item: tuple[NodeID, NodeFailureRecord]) -> str:
    """Sort key ordering ``(node, record)`` pairs by node identifier."""
    return item[0].value
