"""Failure-detection models: what was concluded, and what it cost.

Where :mod:`crawler.core.models.membership` records *what the cluster looked
like*, these record *what an observer decided about it*. That is the line
this milestone draws, and it runs through every model here: a
:class:`MembershipSnapshot` is a fact and needs no configuration to produce,
while a :class:`FailureReport` is a verdict and cannot exist without a
policy.

Everything is immutable, for the reason snapshots are: a report is compared
against the next one, held for a status surface, and read out of a log long
after the cluster has moved on. A verdict that quietly refreshed itself would
make "what changed since we last decided" unanswerable.
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType

from crawler.core.domain import FailureState
from crawler.core.value_objects import DomainName, NodeID

#: States in which a node is not fully healthy and something may need doing.
_DEGRADED: frozenset[FailureState] = frozenset({FailureState.SUSPECTED, FailureState.UNAVAILABLE})


@dataclass(frozen=True, slots=True, kw_only=True)
class NodeFailureRecord:
    """One node's availability, as concluded from a run of observations.

    The record is deliberately thick where a boolean would be thin. "This
    node is unavailable" is not usable on its own: whoever reads it needs to
    know how long it has been absent, when it was last seen, and how many
    observations agree, because those are what distinguish a node worth
    evicting from one that missed a tick.

    Attributes:
        node_id: The node this describes.
        state: What the detector currently concludes.
        missed_observations: Consecutive observations in which the node was
            not present-and-fresh. Reset to zero the moment it is seen again,
            so it measures the *current* absence rather than a lifetime
            total — a node that flaps is not the same as a node that left,
            and a running total would make them indistinguishable.
        seen_observations: Consecutive observations in which the node *was*
            present and fresh. The mirror image, and what promotes a
            recovered node back to healthy.
        last_seen_at: When the node's most recent observed heartbeat was
            sent, or ``None`` if it has never been observed by this detector.
        state_since: When the node entered :attr:`state`. A node suspected
            for two seconds and one suspected for an hour are different
            situations, and this is the only field that tells them apart.
        heartbeat_age_seconds: How stale the node's heartbeat was at the most
            recent observation, or ``None`` if it was not observed at all.
            Distinct from absence: a node can be present in an observation
            and still be overdue, which is the case the heartbeat timeout
            exists to catch.
    """

    node_id: NodeID
    state: FailureState
    missed_observations: int = 0
    seen_observations: int = 0
    last_seen_at: datetime | None = None
    state_since: datetime
    heartbeat_age_seconds: float | None = None

    @property
    def is_healthy(self) -> bool:
        """Whether the node is currently observed and fresh."""
        return self.state is FailureState.HEALTHY

    @property
    def is_degraded(self) -> bool:
        """Whether the node is suspected or unavailable.

        ``RECOVERED`` is deliberately excluded: a node that has come back is
        not degraded, it is on its way to healthy.
        """
        return self.state in _DEGRADED

    @property
    def has_ever_been_seen(self) -> bool:
        """Whether this detector has ever observed the node."""
        return self.last_seen_at is not None

    def age_of_state_seconds(self, at: datetime) -> float:
        """Return how long the node has held :attr:`state`, as of ``at``.

        Takes the instant rather than reading a clock, so a record reports
        the same figure however often it is asked and whoever asks it.
        """
        return (at - self.state_since).total_seconds()


@dataclass(frozen=True, slots=True, kw_only=True)
class FailureTransition:
    """A node moving from one availability conclusion to another.

    Every state change is represented, including the ones that are good
    news. A transition into ``RECOVERED`` matters as much as one into
    ``UNAVAILABLE`` — an operator watching a cluster recover needs the same
    record as one watching it degrade, and an audit that only kept the bad
    half could not answer how long an outage lasted.

    Attributes:
        node_id: The node that moved.
        previous: The state it held before. ``None`` when the detector had
            never seen this node, which is not the same as it having been
            healthy.
        current: The state it holds now.
        at: When the observation that caused the move was taken. Sourced from
            the snapshot rather than from a clock read afterwards, so the
            transition is stamped with the instant it describes.
        reason: Why the policy moved it, in the terms the policy reasons in —
            "missing from 3 consecutive observations", "observed again after
            being unavailable". Written for the log line an operator reads at
            3am.
        held_for_seconds: How long the node held :attr:`previous` before this
            transition. Zero when it had no previous state. Captured at the
            moment of the move, because the record's own ``state_since`` has
            by then already advanced to the new state and the question "how
            long was it unavailable?" would otherwise be unanswerable a
            microsecond after it stopped being.
    """

    node_id: NodeID
    previous: FailureState | None
    current: FailureState
    at: datetime
    reason: str
    held_for_seconds: float = 0.0

    @property
    def is_degradation(self) -> bool:
        """Whether the node moved into a worse state than it held."""
        return _RANK[self.current] > _RANK.get(self.previous, -1)

    @property
    def is_recovery(self) -> bool:
        """Whether the node came back from a degraded state."""
        return self.current is FailureState.RECOVERED


@dataclass(frozen=True, slots=True, kw_only=True)
class FailureReport:
    """What a detector concluded about every node it knows, at one instant.

    The counterpart to :class:`~crawler.core.models.MembershipSnapshot`, and
    the boundary between observing and acting: everything upstream of a
    report is a fact about the store, everything downstream is a consequence
    of a policy. A report is therefore the smallest thing that can be
    replayed to explain why a node was evicted.

    Attributes:
        observed_at: The instant of the observation this was derived from.
        records: Every node the detector currently tracks, in identifier
            order, including ones concluded unavailable. Unavailable nodes
            are retained rather than forgotten because dropping them would
            make a returning node indistinguishable from a brand-new one, and
            recovery would never be reported.
        transitions: State changes caused by this observation. Empty on the
            overwhelming majority of observations, which is the point: a
            healthy cluster produces reports that say nothing happened.
        first_observation: Whether this was the detector's first look. On a
            first look every node enters ``HEALTHY`` from nothing, and saying
            so keeps a startup burst from reading as a wave of recoveries.
        cluster_recovered: Whether this observation returned the cluster to
            fully healthy having previously not been. An *edge*: true on
            exactly one report per degraded period, and false on every
            healthy report before and after it.
        degraded_for_seconds: How long the cluster had been degraded, set
            only on the report where :attr:`cluster_recovered` is true. The
            duration of the incident, available without anyone having to
            correlate two log lines by timestamp.
    """

    observed_at: datetime
    records: Mapping[NodeID, NodeFailureRecord]
    transitions: tuple[FailureTransition, ...] = ()
    first_observation: bool = False
    cluster_recovered: bool = False
    degraded_for_seconds: float | None = None

    def __post_init__(self) -> None:
        # Sorted and wrapped for the same reasons a MembershipSnapshot is:
        # deterministic iteration, and immutability that holds whatever the
        # caller passed in rather than by convention.
        ordered = {node: self.records[node] for node in sorted(self.records, key=_by_value)}
        object.__setattr__(self, "records", MappingProxyType(ordered))

    @property
    def healthy_nodes(self) -> tuple[NodeID, ...]:
        """Nodes currently concluded healthy, in identifier order."""
        return self._in_state(FailureState.HEALTHY)

    @property
    def suspected_nodes(self) -> tuple[NodeID, ...]:
        """Nodes currently suspected, in identifier order."""
        return self._in_state(FailureState.SUSPECTED)

    @property
    def unavailable_nodes(self) -> tuple[NodeID, ...]:
        """Nodes currently concluded unavailable, in identifier order."""
        return self._in_state(FailureState.UNAVAILABLE)

    @property
    def recovered_nodes(self) -> tuple[NodeID, ...]:
        """Nodes that have just come back, in identifier order."""
        return self._in_state(FailureState.RECOVERED)

    @property
    def known_nodes(self) -> tuple[NodeID, ...]:
        """Every node the detector tracks, in identifier order."""
        return tuple(self.records)

    @property
    def cluster_size(self) -> int:
        """How many nodes the detector tracks, whatever their state."""
        return len(self.records)

    @property
    def is_fully_healthy(self) -> bool:
        """Whether no tracked node is suspected or unavailable.

        ``RECOVERED`` counts as healthy enough: the node is publishing again,
        and the state exists to report that it returned, not to withhold
        confidence from it.
        """
        return not any(record.is_degraded for record in self.records.values())

    @property
    def has_transitions(self) -> bool:
        """Whether this observation changed any conclusion."""
        return bool(self.transitions)

    def state_of(self, node_id: NodeID) -> FailureState | None:
        """Return ``node_id``'s concluded state, or ``None`` if untracked.

        ``None`` means "no conclusion has been reached about this node",
        which is distinct from every state in the enum — including
        ``UNAVAILABLE``. A node the detector has never seen has not been
        judged absent; it has not been judged.
        """
        record = self.records.get(node_id)
        return None if record is None else record.state

    def record_for(self, node_id: NodeID) -> NodeFailureRecord | None:
        """Return ``node_id``'s full record, or ``None`` if untracked."""
        return self.records.get(node_id)

    def transition_for(self, node_id: NodeID) -> FailureTransition | None:
        """Return ``node_id``'s transition at this observation, if any."""
        for transition in self.transitions:
            if transition.node_id == node_id:
                return transition
        return None

    def _in_state(self, state: FailureState) -> tuple[NodeID, ...]:
        return tuple(node for node, record in self.records.items() if record.state is state)


@dataclass(frozen=True, slots=True, kw_only=True)
class DomainReassignment:
    """One domain whose owner changed when the ring was rebuilt.

    Attributes:
        domain: The domain that moved.
        previous_owner: Who owned it before the rebuild. ``None`` when the
            ring was empty beforehand and there was no owner to move from.
        current_owner: Who owns it now.
    """

    domain: DomainName
    previous_owner: NodeID | None
    current_owner: NodeID


@dataclass(frozen=True, slots=True, kw_only=True)
class RingRebuildResult:
    """What one ring rebuild changed, and what it cost.

    Recovery does not move ownership; it changes membership and lets
    ownership follow. This is the record of that indirection actually
    happening — which nodes entered and left the ring, and, for the domains
    the caller asked about, which ones consequently changed hands.

    Attributes:
        at: When the rebuild ran.
        previous_nodes: Ring membership before, in identifier order.
        current_nodes: Ring membership after, in identifier order.
        added_nodes: Nodes the rebuild put on the ring.
        removed_nodes: Nodes the rebuild took off it.
        reassignments: Domains whose owner changed, for the domains the
            caller supplied. Only those: ownership is a pure function over an
            unbounded keyspace, so "which domains moved" has no answer
            without someone naming the domains they care about.
        domains_examined: How many domains were checked. Reported separately
            so a ``domains_reassigned`` of zero is readable — with zero
            examined it means "nobody asked", and with a thousand examined it
            means "nothing moved". Those are very different findings.
        duration_seconds: Wall time the rebuild took, measured monotonically.
        skipped_reason: Why no change was applied, or ``None`` if one was.
            A refusal is recorded rather than silently doing nothing, because
            "the ring was left alone deliberately" and "the rebuild ran and
            found nothing to do" look identical in every other field.
    """

    at: datetime
    previous_nodes: tuple[NodeID, ...] = ()
    current_nodes: tuple[NodeID, ...] = ()
    added_nodes: tuple[NodeID, ...] = ()
    removed_nodes: tuple[NodeID, ...] = ()
    reassignments: tuple[DomainReassignment, ...] = ()
    domains_examined: int = 0
    duration_seconds: float = 0.0
    skipped_reason: str | None = None

    @property
    def changed(self) -> bool:
        """Whether ring membership actually moved."""
        return bool(self.added_nodes or self.removed_nodes)

    @property
    def was_skipped(self) -> bool:
        """Whether the rebuild deliberately declined to change anything."""
        return self.skipped_reason is not None

    @property
    def domains_reassigned(self) -> int:
        """How many of the examined domains changed owner."""
        return len(self.reassignments)

    @property
    def reassignment_ratio(self) -> float | None:
        """Fraction of examined domains that moved, or ``None`` if none were.

        The figure consistent hashing is judged on: removing one node from a
        cluster of *N* should move about ``1/N`` of domains, and a number far
        above that means the ring is not doing its job.
        """
        if self.domains_examined == 0:
            return None
        return self.domains_reassigned / self.domains_examined

    @property
    def cluster_size(self) -> int:
        """How many nodes are on the ring after the rebuild."""
        return len(self.current_nodes)


@dataclass(frozen=True, slots=True, kw_only=True)
class RecoveryCycle:
    """One pass of observe → detect → rebuild, and what came of it.

    The unit a recovery loop produces per tick, and the only object that
    holds a verdict and its consequence together. Keeping them in one record
    is what makes "the ring changed because these nodes were concluded
    unavailable" a single fact rather than two log lines that have to be
    correlated by timestamp.

    Attributes:
        report: What the detector concluded at this observation.
        rebuild: What the rebuilder did about it, or ``None`` when nothing
            warranted a rebuild — which is the ordinary case.
        duration_seconds: Wall time for the whole cycle, measured
            monotonically so a clock adjustment mid-cycle cannot produce a
            negative recovery latency.
    """

    report: FailureReport
    rebuild: RingRebuildResult | None = None
    duration_seconds: float = 0.0

    @property
    def observed_at(self) -> datetime:
        """When the observation behind this cycle was taken."""
        return self.report.observed_at

    @property
    def cluster_recovered(self) -> bool:
        """Whether this cycle returned the cluster to fully healthy.

        Read from the report rather than stored again: the detector is the
        one component that knows when a degraded period began, so a second
        copy here would be a field that could disagree with the verdict it
        was copied from.
        """
        return self.report.cluster_recovered

    @property
    def rebuilt(self) -> bool:
        """Whether the ring was actually changed by this cycle."""
        return self.rebuild is not None and self.rebuild.changed

    @property
    def domains_reassigned(self) -> int:
        """How many examined domains changed hands in this cycle."""
        return 0 if self.rebuild is None else self.rebuild.domains_reassigned


def build_records(
    records: Iterable[NodeFailureRecord],
) -> Mapping[NodeID, NodeFailureRecord]:
    """Return ``records`` keyed by node, for constructing a report.

    A small helper rather than a method, so :class:`FailureReport` keeps a
    plain mapping field that a test can build by hand.
    """
    return {record.node_id: record for record in records}


def _by_value(node_id: NodeID) -> str:
    """Sort key giving reports a deterministic node order."""
    return node_id.value


#: Severity ordering, for deciding whether a transition made things worse.
#: ``RECOVERED`` sits alongside ``HEALTHY`` rather than above ``UNAVAILABLE``:
#: coming back is not a further degradation.
_RANK: Mapping[FailureState | None, int] = MappingProxyType(
    {
        None: -1,
        FailureState.HEALTHY: 0,
        FailureState.RECOVERED: 0,
        FailureState.SUSPECTED: 1,
        FailureState.UNAVAILABLE: 2,
    }
)
