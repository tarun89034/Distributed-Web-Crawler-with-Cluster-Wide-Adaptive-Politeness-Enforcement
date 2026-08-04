"""Concrete domain events emitted by the crawler."""

from dataclasses import dataclass
from datetime import datetime

from crawler.core.domain import CrawlPriority, NodeStatus
from crawler.core.events.base import DomainEvent
from crawler.core.models import Heartbeat, MembershipSnapshot, NodeInfo, RateState
from crawler.core.value_objects import URL, DomainName, EnvelopeID, NodeID, URLFingerprint


@dataclass(frozen=True, slots=True, kw_only=True)
class HeartbeatReceived(DomainEvent):
    """A node's heartbeat was received and recorded."""

    heartbeat: Heartbeat


@dataclass(frozen=True, slots=True, kw_only=True)
class URLDiscovered(DomainEvent):
    """A new URL was discovered while parsing a fetched page."""

    url: URL
    depth: int
    parent: URL | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class OwnershipChanged(DomainEvent):
    """Responsibility for a domain moved to a different node."""

    domain: DomainName
    new_owner: NodeID
    previous_owner: NodeID | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class NodeJoined(DomainEvent):
    """A node joined the cluster and entered the hash ring."""

    node: NodeInfo


@dataclass(frozen=True, slots=True, kw_only=True)
class NodeLeft(DomainEvent):
    """A node left the cluster, voluntarily or by liveness timeout."""

    node_id: NodeID


@dataclass(frozen=True, slots=True, kw_only=True)
class RateUpdated(DomainEvent):
    """A domain's rate-limiter state changed."""

    state: RateState


@dataclass(frozen=True, slots=True, kw_only=True)
class URLQueued(DomainEvent):
    """A URL was accepted into this node's local frontier."""

    url: URL
    priority: CrawlPriority
    depth: int
    frontier_depth: int


@dataclass(frozen=True, slots=True, kw_only=True)
class URLDequeued(DomainEvent):
    """A URL was selected for dispatch and left the frontier.

    ``priority`` is the entry's *base* priority. The effective priority it
    was scheduled at — after ageing — is an internal frontier concern and is
    recorded in the frontier's own debug log rather than lifted through the
    port.
    """

    url: URL
    priority: CrawlPriority
    frontier_depth: int


@dataclass(frozen=True, slots=True, kw_only=True)
class FetchStarted(DomainEvent):
    """A request was issued for a URL."""

    url: URL
    domain: DomainName


@dataclass(frozen=True, slots=True, kw_only=True)
class FetchCompleted(DomainEvent):
    """A response was received in full.

    Completion means the transfer finished, not that the server was happy:
    a ``404`` is a completed fetch. Failure is reserved for the cases where
    no response arrived.
    """

    url: URL
    final_url: URL
    status_code: int
    elapsed_seconds: float
    content_length: int
    redirect_count: int


@dataclass(frozen=True, slots=True, kw_only=True)
class FetchFailed(DomainEvent):
    """No response was obtained for a URL."""

    url: URL
    reason: str
    elapsed_seconds: float


@dataclass(frozen=True, slots=True, kw_only=True)
class ParseStarted(DomainEvent):
    """A fetched document was handed to the parser."""

    url: URL
    content_length: int


@dataclass(frozen=True, slots=True, kw_only=True)
class ParseCompleted(DomainEvent):
    """A document was parsed and its links extracted."""

    url: URL
    number_of_links: int
    parse_duration_seconds: float
    encoding: str


@dataclass(frozen=True, slots=True, kw_only=True)
class DispatchAllowed(DomainEvent):
    """Politeness cleared a candidate for dispatch."""

    domain: DomainName
    url: URL
    remaining_tokens: float


@dataclass(frozen=True, slots=True, kw_only=True)
class DispatchBlocked(DomainEvent):
    """Politeness held a candidate back; it remains queued.

    ``retry_after_until`` is set only when an explicit Retry-After deadline
    was the cause, as opposed to an empty token bucket.
    """

    domain: DomainName
    url: URL
    reason: str
    retry_after_until: datetime | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class TokenConsumed(DomainEvent):
    """A domain's token bucket was charged for a dispatch."""

    domain: DomainName
    tokens_consumed: float
    remaining_tokens: float


@dataclass(frozen=True, slots=True, kw_only=True)
class RetryAfterRegistered(DomainEvent):
    """A domain asked to be left alone until a deadline."""

    domain: DomainName
    retry_after_until: datetime


@dataclass(frozen=True, slots=True, kw_only=True)
class URLForwardPrepared(DomainEvent):
    """A URL owned by another node was packaged for forwarding.

    Prepared, not sent. Preparing and transmitting stay separate events
    because they can fail independently: an envelope is always prepared, and
    only then does the network get a chance to lose it.
    """

    url: URL
    destination_node: NodeID
    priority: CrawlPriority


@dataclass(frozen=True, slots=True, kw_only=True)
class HeartbeatPublished(DomainEvent):
    """This node announced itself to the cluster.

    A statement that the signal was *written*, not that anything read it.
    """

    node_id: NodeID
    sequence: int
    sent_at: datetime
    status: NodeStatus
    version: str
    latency_seconds: float


@dataclass(frozen=True, slots=True, kw_only=True)
class MembershipObserved(DomainEvent):
    """The cluster was observed, and a snapshot taken.

    Emitted on every observation, whether or not anything changed. An
    unchanged cluster is itself a fact worth having a record of: it is the
    difference between "nothing happened" and "nobody looked".
    """

    snapshot: MembershipSnapshot
    latency_seconds: float


@dataclass(frozen=True, slots=True, kw_only=True)
class NodeAppeared(DomainEvent):
    """A node was present in this observation and absent from the last.

    Ordinarily a node starting up, but equally one whose heartbeat lapsed
    briefly and came back. The event records the change in what was
    *observed*; it does not claim the node just joined the cluster.
    """

    node_id: NodeID
    first_seen_at: datetime
    status: NodeStatus
    cluster_size: int


@dataclass(frozen=True, slots=True, kw_only=True)
class NodeDisappeared(DomainEvent):
    """A node was present in the last observation and absent from this one.

    **This means "missing from the latest observation". It does not mean
    "failed".** The distinction is the whole point of the event, and
    conflating the two is the mistake this milestone exists to avoid.

    A node leaves an observation for several ordinary reasons: it shut down
    cleanly, it is mid-redeploy, its heartbeat expired while it was briefly
    slow, or the coordination store hiccuped and the read came back short.
    Only some of those are failures, and telling them apart needs a policy —
    how long an absence must last, how many observations must agree, what to
    do about it — that deliberately does not exist yet.

    So nothing acts on this event. Ownership is not reassigned, work is not
    redistributed, and the node is not marked ``DEAD``. It is a record that
    the cluster's membership looked different this time, published so that
    failure detection has something factual to build on when it arrives.

    Attributes:
        node_id: The node missing from this observation.
        last_seen_at: When it last published, according to the previous
            snapshot. How long ago that was is for a later policy to weigh.
        last_status: What it said about itself when it was last seen.
        cluster_size: How many nodes were observed *after* it went missing.
    """

    node_id: NodeID
    last_seen_at: datetime
    last_status: NodeStatus
    cluster_size: int


@dataclass(frozen=True, slots=True, kw_only=True)
class URLAccepted(DomainEvent):
    """A URL was seen for the first time and recorded as seen.

    The moment a URL enters the crawl. Emitted before anything schedules it —
    deduplication decides whether a URL is *new*, never whether or when it is
    crawled.
    """

    url: URL
    fingerprint: URLFingerprint | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class URLSeen(DomainEvent):
    """A URL was rejected as one already recorded.

    High-volume by nature: most links on most pages point somewhere already
    known, and suppressing them is the filter working rather than anything
    going wrong.

    May be a false positive — the filter answers "probably seen" — in which
    case a genuinely new URL is dropped. That is the trade the filter makes,
    and it is why this carries the fingerprint: a URL wrongly suppressed can
    only be investigated through the bits it mapped to.
    """

    url: URL
    fingerprint: URLFingerprint | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class EnvelopeSent(DomainEvent):
    """An envelope was acknowledged by the node that owns its URL.

    ``duplicate`` records that the receiver had already enqueued this
    envelope. That is still a delivery — the work is queued exactly once —
    so it is reported here rather than raised as a failure.
    """

    envelope_id: EnvelopeID
    destination_node: NodeID
    url: URL
    payload_bytes: int
    latency_seconds: float
    attempts: int
    duplicate: bool = False


@dataclass(frozen=True, slots=True, kw_only=True)
class EnvelopeReceived(DomainEvent):
    """An envelope arrived from another node and was admitted.

    ``source_node`` comes from a transport header rather than the envelope,
    so it is advisory: it identifies who sent the bytes, and nothing is
    decided on it.
    """

    envelope_id: EnvelopeID
    url: URL
    payload_bytes: int
    duplicate: bool = False
    source_node: NodeID | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class EnvelopeRejected(DomainEvent):
    """An incoming envelope was refused and no work was queued.

    ``envelope_id`` is ``None`` when the payload could not be parsed far
    enough to establish one, which is itself the reason for most rejections.
    """

    reason: str
    status_code: int
    payload_bytes: int
    envelope_id: EnvelopeID | None = None
    url: URL | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class EnvelopeRetried(DomainEvent):
    """A transient failure delayed an envelope, which will be sent again.

    Emitted before the wait, so the delay is visible while it is happening
    rather than only in hindsight.
    """

    envelope_id: EnvelopeID
    destination_node: NodeID
    attempt: int
    max_attempts: int
    delay_seconds: float
    reason: str
