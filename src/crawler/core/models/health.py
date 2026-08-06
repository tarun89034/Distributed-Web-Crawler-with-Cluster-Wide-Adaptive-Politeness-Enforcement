"""The :class:`ClusterHealth` read model.

A *read model*: it holds no information the cluster does not already have,
decides nothing, and is consulted rather than acted on. Its whole purpose is
that answering "what is the cluster doing right now?" should not require
knowing which of several objects to ask.

Before it, that question was spread across three:
:class:`~crawler.core.models.MembershipSnapshot` knew who was observed,
:class:`~crawler.core.models.FailureReport` knew what was concluded about
them, and :class:`~crawler.core.models.RingRebuildResult` knew what the ring
then did. Each is the right shape for its own job and the wrong shape for a
status endpoint, which wants one object with a stable field set that it can
render, serialise, or diff without reaching through a verdict to get at a
node list.

Adding it changes nothing about how any of those three work. They remain the
authorities; this is a projection of them.
"""

from dataclasses import dataclass
from datetime import datetime

from crawler.core.models.failure import FailureReport
from crawler.core.value_objects import NodeID


@dataclass(frozen=True, slots=True, kw_only=True)
class ClusterHealth:
    """One immutable view of the cluster's current operational state.

    Immutable for the same reason a snapshot is: it exists to be held,
    logged, rendered, and compared with the next one, and a view that
    refreshed itself would make "what changed since we last looked"
    unanswerable — every comparison would find nothing, because both sides
    would have quietly become the present.

    **It carries no verdict machinery.** There are no thresholds here, no
    missed-observation counts, and no state transitions. Those live in
    :class:`~crawler.core.models.FailureReport`, which remains the record an
    eviction is explained from. This says only which nodes are in which
    state, and how many times that has changed — the level, not the
    reasoning that produced it.

    Attributes:
        healthy_nodes: Nodes currently observed and fresh, in identifier
            order. Nodes that have just recovered are included: they are
            publishing again, and the state that says they returned is a
            detail of *how* they got here rather than a qualification on
            their being fine now.
        suspected_nodes: Nodes absent from enough observations to report but
            not enough to act on, in identifier order. By default these still
            hold their domains.
        unavailable_nodes: Nodes the cluster has stopped waiting for, in
            identifier order. These are off the ring, unless recovery is
            disabled.
        membership_generation: How many distinct membership views this
            cluster has held, counting from one. It changes exactly when the
            three node lists above change, so two views sharing a generation
            are known to describe the same membership without comparing the
            lists — which is what makes a status poller cheap.
        ring_generation: How many times the ring has actually been rebuilt to
            a different membership. Distinct from
            :attr:`membership_generation`, and normally smaller: a node
            becoming suspected changes the membership view and, by default,
            leaves the ring alone. Zero means this node has never changed its
            ring — the ordinary state of a healthy cluster that has never
            lost anyone, and the permanent state of one with detection
            disabled.
        observation_time: When the observation behind this view was taken.
            Sourced from that observation rather than from a clock read
            afterwards, so the view is stamped with the instant it describes
            and reports the same figure however long it is kept.
    """

    healthy_nodes: tuple[NodeID, ...] = ()
    suspected_nodes: tuple[NodeID, ...] = ()
    unavailable_nodes: tuple[NodeID, ...] = ()
    membership_generation: int = 0
    ring_generation: int = 0
    observation_time: datetime

    @classmethod
    def of(
        cls,
        report: FailureReport,
        *,
        membership_generation: int,
        ring_generation: int,
    ) -> "ClusterHealth":
        """Project ``report`` into a health view.

        The generations are supplied rather than derived, because neither is
        a property of a single report: both count *changes across* reports,
        which only whoever holds the sequence can know.

        Recovered nodes are folded into :attr:`healthy_nodes` here. That is
        the one place this projection loses information relative to the
        report, and it is deliberate — ``RECOVERED`` exists so that "came
        back" is reportable exactly once, which is a fact about a transition
        and not about the cluster's present state.
        """
        return cls(
            healthy_nodes=tuple(sorted({*report.healthy_nodes, *report.recovered_nodes}, key=_key)),
            suspected_nodes=report.suspected_nodes,
            unavailable_nodes=report.unavailable_nodes,
            membership_generation=membership_generation,
            ring_generation=ring_generation,
            observation_time=report.observed_at,
        )

    @property
    def cluster_size(self) -> int:
        """How many nodes are accounted for, in any state."""
        return len(self.healthy_nodes) + len(self.suspected_nodes) + len(self.unavailable_nodes)

    @property
    def healthy_count(self) -> int:
        """How many nodes are healthy."""
        return len(self.healthy_nodes)

    @property
    def suspected_count(self) -> int:
        """How many nodes are suspected."""
        return len(self.suspected_nodes)

    @property
    def unavailable_count(self) -> int:
        """How many nodes are unavailable."""
        return len(self.unavailable_nodes)

    @property
    def is_fully_healthy(self) -> bool:
        """Whether no node is suspected or unavailable."""
        return not self.suspected_nodes and not self.unavailable_nodes

    @property
    def is_degraded(self) -> bool:
        """Whether some node is suspected or unavailable."""
        return not self.is_fully_healthy

    @property
    def known_nodes(self) -> tuple[NodeID, ...]:
        """Every node in any state, in identifier order."""
        return tuple(
            sorted(
                {*self.healthy_nodes, *self.suspected_nodes, *self.unavailable_nodes},
                key=_key,
            )
        )

    def describes_same_membership_as(self, other: "ClusterHealth | None") -> bool:
        """Return whether ``other`` holds the same nodes in the same states.

        Compares the generation rather than the lists, which is what the
        generation is for. ``None`` — no previous view — is never the same as
        one that exists, since "nothing has been observed" and "these nodes
        were observed" are different answers.
        """
        return other is not None and other.membership_generation == self.membership_generation


def _key(node_id: NodeID) -> str:
    """Sort key giving a health view a deterministic node order."""
    return node_id.value
