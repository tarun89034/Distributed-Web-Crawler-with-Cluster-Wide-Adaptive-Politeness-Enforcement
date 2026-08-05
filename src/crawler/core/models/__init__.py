"""Immutable domain models.

Models are pure data: frozen, keyword-only dataclasses composed of value
objects and primitives. They carry no behaviour — business rules live in the
application services (later milestones). All timestamps are timezone-aware
UTC ``datetime`` values by convention.
"""

from crawler.core.models.bloom import BloomSnapshot
from crawler.core.models.deduplication import DeduplicationResult
from crawler.core.models.dispatch import READY, DispatchCandidate, DispatchDecision
from crawler.core.models.fetch import FetchContext, FetchResult
from crawler.core.models.forwarding import ForwardingEnvelope, ForwardingResult
from crawler.core.models.frontier import FrontierSnapshot, QueueEntry
from crawler.core.models.hashing import RingSnapshot, VirtualNode
from crawler.core.models.heartbeat import UNKNOWN_VERSION, Heartbeat
from crawler.core.models.membership import (
    MembershipDiff,
    MembershipSnapshot,
    NodeStatusChange,
)
from crawler.core.models.node import NodeInfo
from crawler.core.models.ownership import Ownership
from crawler.core.models.parse import ParseResult
from crawler.core.models.politeness import DomainPolitenessView, PolitenessSnapshot
from crawler.core.models.rate import RateFeedback, RateState

__all__ = [
    "READY",
    "UNKNOWN_VERSION",
    "BloomSnapshot",
    "DeduplicationResult",
    "DispatchCandidate",
    "DispatchDecision",
    "DomainPolitenessView",
    "FetchContext",
    "FetchResult",
    "ForwardingEnvelope",
    "ForwardingResult",
    "FrontierSnapshot",
    "Heartbeat",
    "MembershipDiff",
    "MembershipSnapshot",
    "NodeInfo",
    "NodeStatusChange",
    "Ownership",
    "ParseResult",
    "PolitenessSnapshot",
    "QueueEntry",
    "RateFeedback",
    "RateState",
    "RingSnapshot",
    "VirtualNode",
]
