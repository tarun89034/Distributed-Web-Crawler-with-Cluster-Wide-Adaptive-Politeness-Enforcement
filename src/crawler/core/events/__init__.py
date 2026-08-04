"""Lightweight internal domain events.

These are in-process facts, not a message-broker integration. Each event is
an immutable dataclass describing something that happened in the domain.
A dispatcher arrives in a later milestone; until then services construct
these and emit them as structured log records.
"""

from crawler.core.events.base import DomainEvent
from crawler.core.events.events import (
    DispatchAllowed,
    DispatchBlocked,
    EnvelopeReceived,
    EnvelopeRejected,
    EnvelopeRetried,
    EnvelopeSent,
    FetchCompleted,
    FetchFailed,
    FetchStarted,
    HeartbeatPublished,
    HeartbeatReceived,
    MembershipObserved,
    NodeAppeared,
    NodeDisappeared,
    NodeJoined,
    NodeLeft,
    OwnershipChanged,
    ParseCompleted,
    ParseStarted,
    RateUpdated,
    RetryAfterRegistered,
    TokenConsumed,
    URLAccepted,
    URLDequeued,
    URLDiscovered,
    URLForwardPrepared,
    URLQueued,
    URLSeen,
)

__all__ = [
    "DispatchAllowed",
    "DispatchBlocked",
    "DomainEvent",
    "EnvelopeReceived",
    "EnvelopeRejected",
    "EnvelopeRetried",
    "EnvelopeSent",
    "FetchCompleted",
    "FetchFailed",
    "FetchStarted",
    "HeartbeatPublished",
    "HeartbeatReceived",
    "MembershipObserved",
    "NodeAppeared",
    "NodeDisappeared",
    "NodeJoined",
    "NodeLeft",
    "OwnershipChanged",
    "ParseCompleted",
    "ParseStarted",
    "RateUpdated",
    "RetryAfterRegistered",
    "TokenConsumed",
    "URLAccepted",
    "URLDequeued",
    "URLDiscovered",
    "URLForwardPrepared",
    "URLQueued",
    "URLSeen",
]
