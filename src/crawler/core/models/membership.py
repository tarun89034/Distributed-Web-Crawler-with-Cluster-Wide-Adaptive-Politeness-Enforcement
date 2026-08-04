"""The :class:`MembershipSnapshot` model."""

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


def _by_value(node_id: NodeID) -> str:
    """Sort key giving snapshots a deterministic node order."""
    return node_id.value
