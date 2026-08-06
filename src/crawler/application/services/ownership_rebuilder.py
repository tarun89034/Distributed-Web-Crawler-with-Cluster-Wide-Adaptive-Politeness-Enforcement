"""The :class:`OwnershipRebuilder` — recovery by reconstruction, not migration."""

import time
from collections.abc import Iterable
from datetime import datetime
from typing import final

from crawler.application.services.ownership_service import OwnershipService
from crawler.core.clock import Clock, system_clock
from crawler.core.events import DomainEvent, OwnershipRebuilt
from crawler.core.exceptions import HashRingError
from crawler.core.interfaces import EventPublisher
from crawler.core.logging import get_logger
from crawler.core.models import DomainReassignment, RingRebuildResult
from crawler.core.value_objects import DomainName, NodeID

_logger = get_logger(__name__)


@final
class OwnershipRebuilder:
    """Brings the ring in line with the nodes that should be holding domains.

    **Nothing here moves a domain.** There is no hand-off, no transfer, no
    protocol between the node that owned a domain and the node that will.
    Membership changes, the ring is recomputed from it, and ownership follows
    as an arithmetic consequence on every node independently. The rebuilder's
    entire job is the first of those three steps.

    That indirection is what makes recovery cheap and safe, and it is worth
    being precise about why:

    **A migration protocol would need agreement, and agreement is the thing
    this milestone is not building.** Handing a domain from A to B means
    both must concur on when it moved, or the domain is briefly owned by
    both — duplicated crawling, doubled request rates at the target site —
    or by neither. Getting that right across a network that drops messages
    is consensus, and consensus is a large, subtle dependency to take on for
    a problem that recomputation does not have.

    **Recomputation has no intermediate state to be caught in.** A rebuild is
    a set of local ring mutations; a node either has the new membership or
    the old one, and both are complete, self-consistent rings that answer
    every domain. There is no half-migrated domain, because there is no
    migration.

    **Divergence is self-healing.** If two nodes briefly disagree about
    membership they compute different owners for a slice of the keyspace,
    which the forwarding layer already handles: an envelope addressed to a
    node that thinks it belongs elsewhere is answered ``409``, and the next
    observation converges them. A migration protocol that diverged would
    instead have left ownership records that need reconciling.

    **And consistent hashing makes the recomputation cheap.** Removing one
    node from a cluster of *N* moves about ``1/N`` of domains, and moves them
    only onto surviving nodes — never between two nodes that both stayed.
    Re-adding it moves the same slice back. Recomputing ownership for the
    whole keyspace therefore disturbs a small, bounded fraction of it, which
    is exactly the property that makes "just rebuild it" a reasonable answer
    rather than a brutal one.

    Two refusals are built in, because a rebuild is the one operation here
    that can make a working cluster stop working:

    **The local node is never removed.** A node knows it is running; that is
    the one liveness fact it does not have to infer. Letting a node evict
    itself because its own store read came back short would take a healthy
    node out of service on the strength of the least reliable evidence
    available.

    **An empty conclusion is not a conclusion that everyone is gone.** Before
    the first observation, and again if a total store outage leaves every
    peer concluded unavailable, the detector's participating set is empty.
    Acting on it would strip the ring down to this node alone — which on a
    symmetric partition means every node simultaneously claims the entire
    keyspace, the split-brain this design otherwise cannot produce. The
    rebuild declines, says so at WARNING, and leaves the previous ring
    answering. The trade-off is stated plainly: if every peer really has
    died, this node waits instead of taking over, because "all my peers are
    gone" and "I cannot see my peers" are the same observation and the
    second is far more common.
    """

    __slots__ = ("_clock", "_events", "_local_node_id", "_ownership")

    def __init__(
        self,
        ownership: OwnershipService,
        local_node_id: NodeID,
        *,
        clock: Clock | None = None,
        events: EventPublisher | None = None,
    ) -> None:
        """Initialise the rebuilder.

        Args:
            ownership: The existing application service. Reused rather than
                reaching for the ring directly, so registration keeps going
                through one door and the ring the resolver reads is
                necessarily the ring that was changed.
            local_node_id: This node's identity, which the rebuild always
                keeps on the ring.
            clock: Source of the timestamp on the result.
            events: Where this service's events are published, or ``None``
                to leave them as log records only.
        """
        self._ownership = ownership
        self._local_node_id = local_node_id
        self._clock = clock if clock is not None else system_clock
        self._events = events

    def _publish(self, event: DomainEvent) -> None:
        """Publish ``event``, if anything is listening."""
        if self._events is not None:
            self._events.publish(event)

    def rebuild(
        self,
        participating: Iterable[NodeID],
        *,
        domains: Iterable[DomainName] = (),
    ) -> RingRebuildResult:
        """Make ring membership equal ``participating`` and report the effect.

        Idempotent: called with the membership the ring already has, it
        changes nothing and returns a result whose ``changed`` is false. That
        matters because the recovery loop calls it on every tick of a healthy
        cluster, and the overwhelmingly common case must cost nothing.

        Args:
            participating: The nodes that should hold domains, as the
                detector concluded them. The local node is added if absent.
            domains: Domains to measure reassignment over. Ownership is a
                pure function across an unbounded keyspace, so "how many
                domains moved" has no answer until a caller names the ones it
                cares about — typically the domains it currently holds work
                for. Supplying none is fine and is reported honestly as zero
                examined rather than as zero moved.

        Returns:
            What changed, what it cost, and — if the rebuild declined — why.
        """
        started = time.perf_counter()
        at = self._clock()
        current = tuple(self._ownership.members())

        participants = tuple(participating)
        if not participants:
            return self._decline(
                at,
                current,
                started,
                "no node was concluded to participate; keeping the previous membership",
            )

        target = self._target_membership(participants)
        # Both sets are built once. Inlining them into the comprehensions
        # would rebuild each per element, making an unchanged cluster — the
        # case this runs in on almost every observation — quadratic in
        # cluster size.
        current_members, target_members = set(current), set(target)
        to_add = tuple(node for node in target if node not in current_members)
        to_remove = tuple(node for node in current if node not in target_members)
        if not to_add and not to_remove:
            return RingRebuildResult(
                at=at,
                previous_nodes=current,
                current_nodes=current,
                duration_seconds=time.perf_counter() - started,
            )

        tracked = tuple(domains)
        before = self._owners_of(tracked)
        for node_id in to_add:
            self._ownership.register_node(node_id)
        for node_id in to_remove:
            self._ownership.unregister_node(node_id)
        after = self._owners_of(tracked)

        result = RingRebuildResult(
            at=at,
            previous_nodes=current,
            current_nodes=tuple(self._ownership.members()),
            added_nodes=to_add,
            removed_nodes=to_remove,
            reassignments=_reassignments(tracked, before, after),
            domains_examined=len(tracked),
            duration_seconds=time.perf_counter() - started,
        )
        self._report(result)
        return result

    def _target_membership(self, participating: Iterable[NodeID]) -> tuple[NodeID, ...]:
        """Return the membership to install, always including this node."""
        target = set(participating)
        target.add(self._local_node_id)
        return tuple(sorted(target, key=_by_value))

    def _owners_of(self, domains: tuple[DomainName, ...]) -> dict[DomainName, NodeID | None]:
        """Return the current owner of each domain, tolerating an empty ring.

        An empty ring is not an error here. A node starting up rebuilds
        before it has ever registered anyone, and asking who owns a domain in
        that moment has no answer — ``None`` records exactly that, and the
        reassignment it produces is reported with no previous owner rather
        than as a move.
        """
        owners: dict[DomainName, NodeID | None] = {}
        for domain in domains:
            try:
                owners[domain] = self._ownership.owner_for(domain)
            except HashRingError:
                owners[domain] = None
        return owners

    def _decline(
        self,
        at: datetime,
        current: tuple[NodeID, ...],
        started: float,
        reason: str,
    ) -> RingRebuildResult:
        """Return a result recording that the rebuild deliberately did nothing."""
        _logger.warning(
            "ring rebuild declined",
            extra={
                "reason": reason,
                "cluster_size": len(current),
                "nodes": [node.value for node in current],
            },
        )
        return RingRebuildResult(
            at=at,
            previous_nodes=current,
            current_nodes=current,
            duration_seconds=time.perf_counter() - started,
            skipped_reason=reason,
        )

    def _report(self, result: RingRebuildResult) -> None:
        """Record that the ring was rebuilt and what it moved."""
        event = OwnershipRebuilt(
            added_nodes=result.added_nodes,
            removed_nodes=result.removed_nodes,
            cluster_size=result.cluster_size,
            domains_examined=result.domains_examined,
            domains_reassigned=result.domains_reassigned,
            duration_seconds=result.duration_seconds,
        )
        self._publish(event)
        _logger.info(
            "ownership rebuilt",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "added_nodes": [node.value for node in result.added_nodes],
                "removed_nodes": [node.value for node in result.removed_nodes],
                "cluster_size": result.cluster_size,
                "nodes": [node.value for node in result.current_nodes],
                "domains_examined": result.domains_examined,
                "domains_reassigned": result.domains_reassigned,
                "reassignment_ratio": _rounded(result.reassignment_ratio),
                "rebuild_duration_ms": round(result.duration_seconds * 1000, 3),
            },
        )

    def __repr__(self) -> str:
        return f"OwnershipRebuilder(local_node_id={self._local_node_id.value!r})"


def _reassignments(
    domains: tuple[DomainName, ...],
    before: dict[DomainName, NodeID | None],
    after: dict[DomainName, NodeID | None],
) -> tuple[DomainReassignment, ...]:
    """Return the domains whose owner differs between ``before`` and ``after``."""
    moved = []
    for domain in domains:
        previous, current = before.get(domain), after.get(domain)
        if current is not None and previous != current:
            moved.append(
                DomainReassignment(domain=domain, previous_owner=previous, current_owner=current)
            )
    return tuple(moved)


def _rounded(value: float | None) -> float | None:
    """Return ``value`` rounded for logging, preserving ``None``."""
    return None if value is None else round(value, 4)


def _by_value(node_id: NodeID) -> str:
    """Sort key giving ring membership a deterministic order."""
    return node_id.value
