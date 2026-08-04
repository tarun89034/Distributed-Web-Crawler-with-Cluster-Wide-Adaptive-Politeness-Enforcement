"""Concrete domain events emitted by the crawler."""

from dataclasses import dataclass
from datetime import datetime

from crawler.core.domain import CrawlPriority
from crawler.core.events.base import DomainEvent
from crawler.core.models import Heartbeat, NodeInfo, RateState
from crawler.core.value_objects import URL, DomainName, NodeID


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

    Prepared, not sent: transmission belongs to the networking milestone.
    """

    url: URL
    destination_node: NodeID
    priority: CrawlPriority
