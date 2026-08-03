"""Lightweight internal domain events.

These are in-process facts, not a message-broker integration. Each event is
an immutable dataclass describing something that happened in the domain.
A dispatcher arrives in a later milestone.
"""

from crawler.core.events.base import DomainEvent
from crawler.core.events.events import (
    HeartbeatReceived,
    NodeJoined,
    NodeLeft,
    OwnershipChanged,
    RateUpdated,
    URLDiscovered,
)

__all__ = [
    "DomainEvent",
    "HeartbeatReceived",
    "NodeJoined",
    "NodeLeft",
    "OwnershipChanged",
    "RateUpdated",
    "URLDiscovered",
]
