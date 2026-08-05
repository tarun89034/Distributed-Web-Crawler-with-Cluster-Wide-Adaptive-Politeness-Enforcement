"""Membership models: what the cluster looked like, and what changed."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType

from crawler.core.domain import NodeStatus
from crawler.core.models.heartbeat import Heartbeat
from crawler.core.value_objects import NodeID


@dataclass(frozen=True, slots=True, kw_only=True)
class MembershipSnapshot:
    """What the cluster looked like at one instant, and nothing more.

    A snapshot is an *observation*, not a verdict. It records which nodes had
    an unexpired heartbeat when it was taken, what each of them said about
    itself, and when. It does not say which nodes are healthy, which are
    failing, or which should have their work redistributed — those are
    conclusions, they need a policy to reach, and that policy is a later
    milestone's.

    **Why it is immutable.** Two snapshots are compared to see what changed
    between them, so the earlier one has to still mean what it meant when it
    was taken. A mutable view that refreshed itself would make "what changed
    since last time" unanswerable — the previous state would quietly become
    the current one, and every comparison would find nothing. Immutability is
    what makes the comparison a fact rather than a race.

    It also means a snapshot can be held, logged, handed to a status surface,
    or compared long after the cluster moved on, without anything having to
    defend it against concurrent modification.

    Attributes:
        observed_at: UTC time at which the observation was taken. Ages are
            measured against this rather than against "now", so a snapshot
            reports the same figures however long it is kept.
        heartbeats: Each observed node's most recent heartbeat. The heartbeat
            already carries the timestamp, status, and version, so a snapshot
            keeps one mapping rather than several parallel ones that could
            disagree about which node they described.
    """

    observed_at: datetime
    heartbeats: Mapping[NodeID, Heartbeat]

    def __post_init__(self) -> None:
        # Sorted so iteration order is deterministic, and wrapped so the
        # snapshot is immutable whatever the caller passed in rather than
        # immutable by convention.
        ordered = {node: self.heartbeats[node] for node in sorted(self.heartbeats, key=_by_value)}
        object.__setattr__(self, "heartbeats", MappingProxyType(ordered))

    @classmethod
    def of(cls, heartbeats: Iterable[Heartbeat], *, observed_at: datetime) -> "MembershipSnapshot":
        """Build a snapshot from the heartbeats an observation returned.

        Later heartbeats win if a node somehow appears twice, which keeps the
        snapshot well-defined without the caller having to deduplicate.
        """
        return cls(
            observed_at=observed_at,
            heartbeats={heartbeat.node_id: heartbeat for heartbeat in heartbeats},
        )

    @property
    def active_nodes(self) -> tuple[NodeID, ...]:
        """Nodes present in this observation, in identifier order.

        "Active" means exactly *seen*: the node had an unexpired heartbeat
        when the snapshot was taken. It carries no claim that the node is
        working, reachable, or making progress.
        """
        return tuple(self.heartbeats)

    @property
    def cluster_size(self) -> int:
        """How many nodes were observed."""
        return len(self.heartbeats)

    @property
    def is_empty(self) -> bool:
        """Whether no node was observed at all."""
        return not self.heartbeats

    @property
    def heartbeat_timestamps(self) -> Mapping[NodeID, datetime]:
        """When each observed node last published."""
        return MappingProxyType(
            {node: heartbeat.sent_at for node, heartbeat in self.heartbeats.items()}
        )

    @property
    def node_statuses(self) -> Mapping[NodeID, NodeStatus]:
        """What each observed node said about its own lifecycle state."""
        return MappingProxyType(
            {node: heartbeat.status for node, heartbeat in self.heartbeats.items()}
        )

    @property
    def oldest_heartbeat(self) -> datetime | None:
        """The least recent heartbeat observed, or ``None`` if none were.

        The figure worth watching: it bounds how stale the cluster's picture
        of itself is. It is reported, not acted on — a heartbeat being old is
        not yet a statement that anything is wrong.
        """
        return min(self.heartbeat_timestamps.values(), default=None)

    @property
    def newest_heartbeat(self) -> datetime | None:
        """The most recent heartbeat observed, or ``None`` if none were."""
        return max(self.heartbeat_timestamps.values(), default=None)

    @property
    def oldest_heartbeat_age_seconds(self) -> float | None:
        """How stale the least recent heartbeat was when this was taken."""
        oldest = self.oldest_heartbeat
        return None if oldest is None else (self.observed_at - oldest).total_seconds()

    def heartbeat_for(self, node_id: NodeID) -> Heartbeat | None:
        """Return ``node_id``'s observed heartbeat, or ``None`` if unseen."""
        return self.heartbeats.get(node_id)

    def status_of(self, node_id: NodeID) -> NodeStatus | None:
        """Return what ``node_id`` said about itself, or ``None`` if unseen.

        ``None`` means "not observed", which is emphatically not the same as
        ``DEAD``. Turning an absence into a status is failure detection.
        """
        heartbeat = self.heartbeats.get(node_id)
        return None if heartbeat is None else heartbeat.status

    def age_of(self, node_id: NodeID) -> float | None:
        """Return how stale ``node_id``'s heartbeat was, or ``None``."""
        heartbeat = self.heartbeats.get(node_id)
        return None if heartbeat is None else (self.observed_at - heartbeat.sent_at).total_seconds()

    def contains(self, node_id: NodeID) -> bool:
        """Return whether ``node_id`` was observed."""
        return node_id in self.heartbeats

    def appeared_since(self, previous: "MembershipSnapshot | None") -> tuple[NodeID, ...]:
        """Return nodes present here that were absent from ``previous``.

        A ``None`` previous snapshot means this is the first observation, and
        every node counts as newly appeared — there is no earlier state for
        them to have been present in.
        """
        if previous is None:
            return self.active_nodes
        return tuple(node for node in self.heartbeats if node not in previous.heartbeats)

    def disappeared_since(self, previous: "MembershipSnapshot | None") -> tuple[NodeID, ...]:
        """Return nodes present in ``previous`` that are absent here.

        **Absent, not failed.** A node leaves an observation for several
        ordinary reasons: it shut down cleanly, it is being redeployed, its
        heartbeat expired while it was briefly slow, or the store was
        unreachable for a moment. Deciding which of those happened — and
        whether anything should be done about it — is failure detection, and
        nothing in this model attempts it.
        """
        if previous is None:
            return ()
        return tuple(node for node in previous.heartbeats if node not in self.heartbeats)


@dataclass(frozen=True, slots=True, kw_only=True)
class NodeStatusChange:
    """A node that stayed in the cluster but changed what it says about itself.

    Distinct from an arrival or a departure: the node was observed both
    times, so this is a change in its *declaration*, not in its presence.

    Attributes:
        node_id: The node that changed.
        previous: What it declared in the earlier observation.
        current: What it declares now.
    """

    node_id: NodeID
    previous: NodeStatus
    current: NodeStatus


@dataclass(frozen=True, slots=True, kw_only=True)
class MembershipDiff:
    """What changed between two observations of the cluster.

    A snapshot answers "who was there?"; a diff answers "what moved?". The
    second question is the one anything watching the cluster actually asks,
    and computing it once — here, from the pair of snapshots — means every
    consumer sees the same answer rather than each re-deriving it.

    **Why this exists separately from failure detection.** The comparison and
    the verdict are different jobs with different stability. *What changed*
    is arithmetic: set difference over two immutable observations, with
    exactly one right answer and no configuration. *Whether a change means
    something is wrong* is policy: how long an absence must persist, how many
    observations must agree, whether one observer's reading is enough to act
    on. Policy is the part that gets tuned and rewritten; arithmetic is not.

    Leaving the comparison inside a detector would fuse the two. Every change
    to a timeout rule would touch the code that computes set differences, and
    a second consumer — a status endpoint, a metrics exporter, an audit log —
    would have to re-implement the comparison or import the detector to get
    at it. Separating them means the detector consumes this and adds only its
    judgement, and anything else that wants to know what changed can have it
    without inheriting a policy it did not ask for.

    So nothing here interprets. ``removed_nodes`` lists nodes absent from the
    current observation — **absent, not failed**, for all the reasons
    :class:`~crawler.core.events.NodeDisappeared` sets out. A diff records
    the movement and stops.

    Attributes:
        previous_snapshot: The earlier observation, or ``None`` when this is
            the first one taken.
        current_snapshot: The observation just taken.
        added_nodes: Nodes present now and absent before, in identifier
            order. On a first observation every node is added — there is no
            earlier state for them to have been present in.
        removed_nodes: Nodes present before and absent now, in identifier
            order.
        status_changes: Nodes observed in *both* snapshots whose declared
            status differs. A node that arrived or left is not a status
            change; its presence changed, not its declaration.
    """

    previous_snapshot: "MembershipSnapshot | None"
    current_snapshot: MembershipSnapshot
    added_nodes: tuple[NodeID, ...] = ()
    removed_nodes: tuple[NodeID, ...] = ()
    status_changes: tuple[NodeStatusChange, ...] = ()

    @classmethod
    def between(
        cls, previous: "MembershipSnapshot | None", current: MembershipSnapshot
    ) -> "MembershipDiff":
        """Return the changes from ``previous`` to ``current``.

        Pure: it reads two immutable snapshots and writes nothing. Calling it
        twice with the same pair yields the same answer, which is what lets a
        diff be recomputed, cached, or discarded freely.
        """
        return cls(
            previous_snapshot=previous,
            current_snapshot=current,
            added_nodes=current.appeared_since(previous),
            removed_nodes=current.disappeared_since(previous),
            status_changes=_status_changes(previous, current),
        )

    @property
    def observed_at(self) -> datetime:
        """When the current observation was taken."""
        return self.current_snapshot.observed_at

    @property
    def cluster_size(self) -> int:
        """How many nodes were observed after these changes."""
        return self.current_snapshot.cluster_size

    @property
    def is_first_observation(self) -> bool:
        """Whether there was no earlier snapshot to compare against."""
        return self.previous_snapshot is None

    @property
    def has_changes(self) -> bool:
        """Whether anything moved at all.

        ``False`` is a useful, ordinary answer: a healthy cluster reports it
        on nearly every observation.
        """
        return bool(self.added_nodes or self.removed_nodes or self.status_changes)

    @property
    def changed_nodes(self) -> tuple[NodeID, ...]:
        """Every node touched by this diff, in identifier order."""
        touched = {*self.added_nodes, *self.removed_nodes}
        touched.update(change.node_id for change in self.status_changes)
        return tuple(sorted(touched, key=_by_value))

    def status_change_for(self, node_id: NodeID) -> NodeStatusChange | None:
        """Return ``node_id``'s status change, or ``None`` if it did not change."""
        for change in self.status_changes:
            if change.node_id == node_id:
                return change
        return None


def _status_changes(
    previous: "MembershipSnapshot | None", current: MembershipSnapshot
) -> tuple[NodeStatusChange, ...]:
    """Return declaration changes among nodes observed in both snapshots."""
    if previous is None:
        return ()
    changes = []
    for node_id, heartbeat in current.heartbeats.items():
        before = previous.heartbeat_for(node_id)
        if before is not None and before.status is not heartbeat.status:
            changes.append(
                NodeStatusChange(node_id=node_id, previous=before.status, current=heartbeat.status)
            )
    return tuple(changes)


def _by_value(node_id: NodeID) -> str:
    """Sort key giving snapshots a deterministic node order."""
    return node_id.value
