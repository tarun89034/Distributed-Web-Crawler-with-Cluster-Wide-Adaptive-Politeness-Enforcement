"""The :class:`HeartbeatPublisher`."""

import time

from crawler.core.clock import Clock, system_clock
from crawler.core.domain import NodeStatus
from crawler.core.events import DomainEvent, HeartbeatPublished
from crawler.core.interfaces import EventPublisher, HeartbeatRepository
from crawler.core.logging import get_logger
from crawler.core.models import UNKNOWN_VERSION, Heartbeat
from crawler.core.value_objects import NodeID

_logger = get_logger(__name__)


class HeartbeatPublisher:
    """Announces this node to the cluster, one heartbeat at a time.

    The publisher performs exactly one operation and returns. It owns no
    timer, no loop, and no sleep: how often it runs is
    :class:`~crawler.infrastructure.scheduling.HeartbeatScheduler`'s business,
    and keeping the two apart is what lets "what a heartbeat says" be tested
    without waiting and "how often it is said" be tested without a store.

    **Publication never blocks crawling.** The scheduler runs this on its own
    background task, so a slow or failing store delays the next heartbeat and
    nothing else — the fetch loop never awaits a heartbeat and never learns
    that one failed.

    Failures are raised, not swallowed. The publisher's job is to report
    honestly whether the signal was written; deciding that a failed
    publication is survivable and should simply be retried is the scheduler's
    policy, and putting it here would leave a caller unable to tell a
    published heartbeat from a lost one.
    """

    def __init__(
        self,
        repository: HeartbeatRepository,
        node_id: NodeID,
        *,
        version: str = UNKNOWN_VERSION,
        status: NodeStatus = NodeStatus.ACTIVE,
        clock: Clock | None = None,
        events: EventPublisher | None = None,
    ) -> None:
        """Initialise the publisher.

        Args:
            repository: Where heartbeats are written. The store applies the
                TTL that makes a heartbeat expire on its own, so a node that
                stops publishing disappears without anyone deleting it.
            node_id: Identity of this node — the subject of every heartbeat
                it publishes.
            version: The release this node runs, so a cluster mid-upgrade is
                visible in an observation rather than having to be inferred.
            status: What this node declares about itself. ``ACTIVE`` in
                practice: a node cannot report itself ``SUSPECTED`` or
                ``DEAD``, since both are conclusions an observer reaches
                about a node that has gone quiet, and a node that has gone
                quiet publishes nothing at all.
            clock: Source of the ``sent_at`` stamp; injectable so tests
                assert exact timestamps.
            events: Where this service's events are published, or ``None``
                to leave them as log records only.
        """
        self._repository = repository
        self._node_id = node_id
        self._version = version
        self._status = status
        self._clock = clock if clock is not None else system_clock
        self._sequence = 0
        self._events = events

    def _publish(self, event: DomainEvent) -> None:
        """Publish ``event``, if anything is listening."""
        if self._events is not None:
            self._events.publish(event)

    @property
    def node_id(self) -> NodeID:
        """Identity of the node this publisher speaks for."""
        return self._node_id

    @property
    def sequence(self) -> int:
        """How many heartbeats have been published."""
        return self._sequence

    async def publish(self) -> Heartbeat:
        """Publish one heartbeat and return what was written.

        The sequence number advances only on success, so it counts heartbeats
        the cluster could actually have seen. A number that advanced on
        failure would let a receiver infer a gap where none was published,
        which is exactly the kind of false signal this layer must not create.

        Raises:
            PersistenceError: If the heartbeat could not be written.
        """
        heartbeat = Heartbeat(
            node_id=self._node_id,
            sequence=self._sequence + 1,
            sent_at=self._clock(),
            status=self._status,
            version=self._version,
        )
        # Monotonic, so a wall-clock adjustment mid-write cannot report a
        # negative latency.
        started = time.perf_counter()
        await self._repository.publish_heartbeat(heartbeat)
        elapsed = time.perf_counter() - started
        self._sequence = heartbeat.sequence

        event = HeartbeatPublished(
            node_id=heartbeat.node_id,
            sequence=heartbeat.sequence,
            sent_at=heartbeat.sent_at,
            status=heartbeat.status,
            version=heartbeat.version,
            latency_seconds=elapsed,
        )
        self._publish(event)
        _logger.debug(
            "heartbeat published",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "node_id": heartbeat.node_id.value,
                "sequence": heartbeat.sequence,
                "status": heartbeat.status.value,
                "version": heartbeat.version,
                "latency_ms": round(elapsed * 1000, 3),
            },
        )
        return heartbeat
