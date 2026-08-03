"""Concrete domain events emitted by the crawler."""

from dataclasses import dataclass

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
