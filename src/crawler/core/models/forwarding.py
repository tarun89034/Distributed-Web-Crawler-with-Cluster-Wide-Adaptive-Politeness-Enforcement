"""Forwarding models: the envelope in flight and the receipt it earns."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import MappingProxyType

from crawler.core.domain import CrawlPriority
from crawler.core.models.frontier import QueueEntry
from crawler.core.value_objects import URL, EnvelopeID, NodeID


def _utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True, slots=True, kw_only=True)
class ForwardingEnvelope:
    """A URL destined for another node.

    Routing and transport stay separate. Routing decides *that* a URL belongs
    elsewhere and packages it; the networking layer decides *how* it travels.
    An envelope is therefore a plain immutable value with no transport
    machinery attached — no socket, no serialisation, no retry state. It is
    the unit the transport moves, not a description of how to move it.

    The payload is the :class:`QueueEntry` itself rather than a flattened
    copy of its fields. That keeps the envelope lossless — the receiving node
    can enqueue it directly, with depth, parent, and discovery time intact —
    and avoids a second model that would have to be kept in step with
    ``QueueEntry``. ``url`` and ``priority`` are exposed as properties for
    callers that only need those.

    Attributes:
        destination_node: The node that owns the URL and should crawl it.
            Assigned by the router from the local ring; the transport reads
            it as an address and never recomputes it.
        entry: The work item, ready to be enqueued on arrival.
        envelope_id: Identity of this transmission unit. Defaults to a fresh
            identifier, so an envelope always has one; a retry re-sends the
            *same* envelope and therefore the same id, which is what lets the
            receiver recognise a redelivery.
        created_at: When the envelope was packaged, in UTC. Distinct from
            ``entry.discovered_at``: a URL may be discovered long before it is
            addressed, and the gap between the two is forwarding latency.
        metadata: Free-form annotations for the transport layer — a trace id,
            for instance. Never load-bearing for crawl behaviour; anything the
            receiver must act on belongs in ``entry``.
    """

    destination_node: NodeID
    entry: QueueEntry
    envelope_id: EnvelopeID = field(default_factory=EnvelopeID.generate)
    created_at: datetime = field(default_factory=_utc_now)
    metadata: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "metadata", MappingProxyType(dict(self.metadata)))

    @property
    def url(self) -> URL:
        """The URL being forwarded."""
        return self.entry.url

    @property
    def priority(self) -> CrawlPriority:
        """The scheduling priority the URL carries to its destination."""
        return self.entry.priority


@dataclass(frozen=True, slots=True, kw_only=True)
class ForwardingReceipt:
    """The outcome of handing one envelope to its owner.

    A receipt exists only when the destination acknowledged the envelope.
    Every other outcome raises, so a returned receipt is proof of delivery
    rather than something a caller has to inspect for success.

    Attributes:
        envelope_id: The envelope that was delivered.
        destination_node: The node that acknowledged it.
        duplicate: Whether the receiver recognised the envelope as one it had
            already enqueued. A duplicate is a *successful* delivery — the
            work is queued exactly once, which is the point — so it is
            reported rather than raised.
        attempts: Transport attempts made, including the successful one.
            ``1`` means it went first time.
        latency_seconds: Wall time from the first attempt to the
            acknowledgement, so retries and backoff are included.
        payload_bytes: Size of the serialised envelope on the wire.
    """

    envelope_id: EnvelopeID
    destination_node: NodeID
    duplicate: bool = False
    attempts: int = 1
    latency_seconds: float = 0.0
    payload_bytes: int = 0
