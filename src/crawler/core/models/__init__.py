"""Immutable domain models.

Models are pure data: frozen, keyword-only dataclasses composed of value
objects and primitives. They carry no behaviour — business rules live in the
application services. All timestamps are timezone-aware UTC ``datetime``
values by convention.
"""

from crawler.core.models.bloom import BloomSnapshot
from crawler.core.models.canonical import (
    REASON_CROSS_HOST,
    REASON_SAME_HOST,
    REASON_SELF,
    CanonicalVerdict,
)
from crawler.core.models.crawl import CrawlOutcome, CrawlProgress
from crawler.core.models.deduplication import DeduplicationResult
from crawler.core.models.dispatch import READY, DispatchCandidate, DispatchDecision
from crawler.core.models.eventing import (
    MODE_INLINE,
    MODE_QUEUED,
    EventDispatchSnapshot,
    SubscriberReport,
)
from crawler.core.models.failure import (
    DomainReassignment,
    FailureReport,
    FailureTransition,
    NodeFailureRecord,
    RecoveryCycle,
    RingRebuildResult,
    build_records,
)
from crawler.core.models.fetch import FetchContext, FetchResult
from crawler.core.models.forwarding import ForwardingEnvelope, ForwardingResult
from crawler.core.models.frontier import FrontierSnapshot, QueueEntry
from crawler.core.models.hashing import RingSnapshot, VirtualNode
from crawler.core.models.health import ClusterHealth
from crawler.core.models.heartbeat import UNKNOWN_VERSION, Heartbeat
from crawler.core.models.membership import (
    MembershipDiff,
    MembershipSnapshot,
    NodeStatusChange,
)
from crawler.core.models.node import NodeInfo
from crawler.core.models.operations import (
    CheckReport,
    DiagnosticsReport,
    EffectiveConfiguration,
    OperationalCheck,
    PhaseRecord,
    ReadinessReport,
    ShutdownReport,
    build_report,
)
from crawler.core.models.ownership import Ownership
from crawler.core.models.parse import ParseResult
from crawler.core.models.politeness import DomainPolitenessView, PolitenessSnapshot
from crawler.core.models.rate import DomainRateState, RateFeedback, RateSnapshot, RateState
from crawler.core.models.retry import (
    REASON_DISABLED,
    REASON_EXHAUSTED,
    REASON_PERMANENT,
    REASON_TRANSIENT,
    FetchFailure,
    RetryDecision,
)
from crawler.core.models.robots import (
    ALLOWED,
    REASON_DISALLOWED,
    REASON_UNREACHABLE,
    RobotsRule,
    RobotsRules,
    RobotsSnapshot,
    RobotsVerdict,
)

__all__ = [
    "ALLOWED",
    "MODE_INLINE",
    "MODE_QUEUED",
    "READY",
    "REASON_CROSS_HOST",
    "REASON_DISABLED",
    "REASON_DISALLOWED",
    "REASON_EXHAUSTED",
    "REASON_PERMANENT",
    "REASON_SAME_HOST",
    "REASON_SELF",
    "REASON_TRANSIENT",
    "REASON_UNREACHABLE",
    "UNKNOWN_VERSION",
    "BloomSnapshot",
    "CanonicalVerdict",
    "CheckReport",
    "ClusterHealth",
    "CrawlOutcome",
    "CrawlProgress",
    "DeduplicationResult",
    "DiagnosticsReport",
    "DispatchCandidate",
    "DispatchDecision",
    "DomainPolitenessView",
    "DomainRateState",
    "DomainReassignment",
    "EffectiveConfiguration",
    "EventDispatchSnapshot",
    "FailureReport",
    "FailureTransition",
    "FetchContext",
    "FetchFailure",
    "FetchResult",
    "ForwardingEnvelope",
    "ForwardingResult",
    "FrontierSnapshot",
    "Heartbeat",
    "MembershipDiff",
    "MembershipSnapshot",
    "NodeFailureRecord",
    "NodeInfo",
    "NodeStatusChange",
    "OperationalCheck",
    "Ownership",
    "ParseResult",
    "PhaseRecord",
    "PolitenessSnapshot",
    "QueueEntry",
    "RateFeedback",
    "RateSnapshot",
    "RateState",
    "ReadinessReport",
    "RecoveryCycle",
    "RetryDecision",
    "RingRebuildResult",
    "RingSnapshot",
    "RobotsRule",
    "RobotsRules",
    "RobotsSnapshot",
    "RobotsVerdict",
    "ShutdownReport",
    "SubscriberReport",
    "VirtualNode",
    "build_records",
    "build_report",
]
