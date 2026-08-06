"""The :class:`ForwardingService`."""

from crawler.application.services.scheduler_service import SchedulerService
from crawler.core.events import DomainEvent, EnvelopeReceived, EnvelopeRejected, EnvelopeSent
from crawler.core.exceptions import EnvelopeRejectedError
from crawler.core.interfaces import EnvelopeRegistry, EventPublisher, ForwardingTransport
from crawler.core.logging import get_logger
from crawler.core.models import ForwardingEnvelope, ForwardingResult
from crawler.core.value_objects import NodeID

_logger = get_logger(__name__)

#: Status code reported for an envelope addressed to a different node.
#: Chosen from the sender's never-retry set: redelivering a misdirected
#: envelope to the same peer cannot ever produce a different answer.
MISDIRECTED_STATUS = 409


class ForwardingService:
    """Moves envelopes between this node and its peers, in both directions.

    One service rather than two because the two halves are the same rule seen
    from either end: an envelope belongs to exactly one node, and it should be
    queued there exactly once. Sending enforces the first half, accepting
    enforces the second.

    Nothing here knows how an envelope travels. The transport is a port, the
    registry is a port, and swapping HTTP for a queue changes neither this
    class nor anything above it.

    **Ownership is never recomputed on arrival.** The service checks only
    that the envelope names *this* node — a cheap misdelivery guard against a
    stale peer address — and does not consult the ring to second-guess the
    sender. Two nodes independently resolving ownership for one URL is how a
    cluster ends up with two answers; the sender's ring already answered, and
    a receiver that disagreed could bounce work back and forth indefinitely.
    """

    def __init__(
        self,
        transport: ForwardingTransport,
        registry: EnvelopeRegistry,
        scheduler: SchedulerService,
        local_node_id: NodeID,
        *,
        events: EventPublisher | None = None,
    ) -> None:
        """Initialise the service.

        Args:
            transport: Carries envelopes to their owning node.
            registry: Remembers envelopes already admitted here, so a
                redelivered one is acknowledged rather than queued twice.
            scheduler: Receives admitted work, by the same path local URLs
                take. A forwarded URL is ordinary work once it arrives, and
                giving it a second entry point would mean two places where
                the frontier can be filled.
            local_node_id: Identity of this node, compared against an
                arriving envelope's destination.
            events: Where this service's events are published, or ``None``
                to leave them as log records only.
        """
        self._transport = transport
        self._registry = registry
        self._scheduler = scheduler
        self._local_node_id = local_node_id
        # Monotonic counters, read by the metrics endpoint and by nothing
        # else. They influence no decision here — a counter that changed
        # behaviour would make observing the crawler part of running it.
        self._sent = 0
        self._sent_duplicates = 0
        self._accepted = 0
        self._accepted_duplicates = 0
        self._events = events

    def _publish(self, event: DomainEvent) -> None:
        """Publish ``event``, if anything is listening."""
        if self._events is not None:
            self._events.publish(event)

    @property
    def local_node_id(self) -> NodeID:
        """Identity of the node this service runs on."""
        return self._local_node_id

    @property
    def sent_count(self) -> int:
        """Envelopes this node has successfully handed to a peer."""
        return self._sent

    @property
    def sent_duplicate_count(self) -> int:
        """Of those, how many the peer reported it already held.

        Worth watching beside :attr:`sent_count`: a duplicate means a retry
        succeeded twice over, so a rising ratio is a transport losing
        acknowledgements rather than a routing problem.
        """
        return self._sent_duplicates

    @property
    def accepted_count(self) -> int:
        """Envelopes this node has admitted from peers."""
        return self._accepted

    @property
    def accepted_duplicate_count(self) -> int:
        """Of those, how many were redeliveries this node already held."""
        return self._accepted_duplicates

    async def forward(self, envelope: ForwardingEnvelope) -> ForwardingResult:
        """Hand ``envelope`` to the node that owns its URL.

        Args:
            envelope: A prepared envelope, typically the return value of
                :meth:`RoutingService.route`.

        Returns:
            The destination's acknowledgement. One reporting ``duplicate`` is
            a success — the receiver already held this envelope. The envelope
            it refers to is the one passed in, which is why the result does
            not repeat its identity.

        Raises:
            ForwardingError: If the destination has no configured address.
            EnvelopeRejectedError: If the destination refused it permanently.
            ForwardingUnavailableError: If it could not be delivered within
                the transport's attempt budget.
        """
        result = await self._transport.send(envelope)
        self._sent += 1
        if result.duplicate:
            self._sent_duplicates += 1
        event = EnvelopeSent(
            envelope_id=envelope.envelope_id,
            destination_node=result.destination_node,
            url=envelope.url,
            payload_bytes=result.payload_bytes,
            latency_seconds=result.latency_seconds,
            attempts=result.attempts,
            duplicate=result.duplicate,
        )
        self._publish(event)
        _logger.info(
            "envelope sent",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "envelope_id": str(envelope.envelope_id),
                "destination_node": result.destination_node.value,
                "url": envelope.url.value,
                "priority": envelope.priority.name,
                "duplicate": result.duplicate,
                "attempts": result.attempts,
                "latency_ms": round(result.latency_seconds * 1000, 2),
                "bytes": result.payload_bytes,
            },
        )
        return result

    async def accept(
        self,
        envelope: ForwardingEnvelope,
        *,
        source_node: NodeID | None = None,
        payload_bytes: int = 0,
    ) -> bool:
        """Admit ``envelope`` into this node's frontier.

        Args:
            envelope: The arriving envelope, already deserialised.
            source_node: Who sent it, if the transport could tell. Advisory:
                it is logged and nothing is decided on it.
            payload_bytes: Size of the payload as received, for the record.

        Returns:
            ``True`` if the work was newly queued, ``False`` if this envelope
            had already been admitted. A duplicate is not an error — it is
            the mechanism working — so it is reported rather than raised.

        Raises:
            EnvelopeRejectedError: If the envelope is addressed to a
                different node.
            FrontierFullError: If the frontier is at capacity. Propagated
                deliberately: the transport turns it into backpressure the
                sender can retry against, which is strictly better than
                accepting work this node cannot hold.
        """
        if envelope.destination_node != self._local_node_id:
            self._log_rejected(
                envelope,
                payload_bytes,
                f"envelope is addressed to node {envelope.destination_node.value!r}, "
                f"this is node {self._local_node_id.value!r}",
                MISDIRECTED_STATUS,
            )
            raise EnvelopeRejectedError(
                f"envelope {envelope.envelope_id} is addressed to node "
                f"{envelope.destination_node.value!r}, not {self._local_node_id.value!r}"
            )

        first_sighting = self._registry.register(envelope.envelope_id)
        if first_sighting:
            # Registering first keeps the check and the record atomic, which
            # is what makes concurrent redelivery safe. But recording an id
            # is a claim to have taken responsibility for the envelope, so if
            # admission then fails the claim has to be withdrawn: otherwise
            # the sender's retry would be answered "duplicate, already
            # queued" for work that was never queued, and the URL would
            # vanish between a 503 and a 202.
            try:
                await self._scheduler.submit(envelope.entry)
            except Exception:
                self._registry.forget(envelope.envelope_id)
                raise

        self._accepted += 1
        if not first_sighting:
            self._accepted_duplicates += 1
        event = EnvelopeReceived(
            envelope_id=envelope.envelope_id,
            url=envelope.url,
            payload_bytes=payload_bytes,
            duplicate=not first_sighting,
            source_node=source_node,
        )
        self._publish(event)
        _logger.info(
            "envelope received",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "envelope_id": str(envelope.envelope_id),
                "url": envelope.url.value,
                "priority": envelope.priority.name,
                "depth": envelope.entry.depth,
                "duplicate": not first_sighting,
                "source_node": source_node.value if source_node is not None else None,
                "bytes": payload_bytes,
                "seen_envelopes": self._registry.size,
            },
        )
        return first_sighting

    def _log_rejected(
        self,
        envelope: ForwardingEnvelope,
        payload_bytes: int,
        reason: str,
        status_code: int,
    ) -> None:
        """Record that an arriving envelope was refused, and why."""
        event = EnvelopeRejected(
            reason=reason,
            status_code=status_code,
            payload_bytes=payload_bytes,
            envelope_id=envelope.envelope_id,
            url=envelope.url,
        )
        self._publish(event)
        _logger.warning(
            "envelope rejected",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "envelope_id": str(envelope.envelope_id),
                "url": envelope.url.value,
                "reason": reason,
                "status": status_code,
                "bytes": payload_bytes,
            },
        )
