"""Ports of the hexagonal architecture.

Every boundary the crawler crosses — persistence, networking, hashing,
scheduling, reporting, configuration — is expressed here as a
``typing.Protocol``. The core and application layers depend only on these
protocols; concrete adapters live in ``crawler.infrastructure`` and are
wired in at the composition root. No implementations exist in this package.
"""

from crawler.core.interfaces.canonical import CanonicalPolicy
from crawler.core.interfaces.configuration import ConfigurationProvider
from crawler.core.interfaces.coordination import (
    HashRing,
    OwnershipResolver,
    Scheduler,
    StatusReporter,
)
from crawler.core.interfaces.crawling import Fetcher, Parser
from crawler.core.interfaces.dispatch_gate import DispatchGate
from crawler.core.interfaces.eventing import (
    EventDispatcher,
    EventPublisher,
    EventSubscriber,
)
from crawler.core.interfaces.fingerprinting import URLFingerprinter
from crawler.core.interfaces.forwarding import EnvelopeRegistry, ForwardingTransport
from crawler.core.interfaces.frontier import Frontier
from crawler.core.interfaces.rate_policy import (
    CrawlDelaySink,
    RateFeedbackReporter,
    RateFeedbackSink,
    RatePolicy,
)
from crawler.core.interfaces.repositories import (
    BloomRepository,
    FrontierRepository,
    HeartbeatRepository,
    OwnershipRepository,
    RateRepository,
    RingMembershipRepository,
)
from crawler.core.interfaces.retry import RetryBackoffSink, RetryPolicy
from crawler.core.interfaces.robots import RobotsPolicy

__all__ = [
    "BloomRepository",
    "CanonicalPolicy",
    "ConfigurationProvider",
    "CrawlDelaySink",
    "DispatchGate",
    "EnvelopeRegistry",
    "EventDispatcher",
    "EventPublisher",
    "EventSubscriber",
    "Fetcher",
    "ForwardingTransport",
    "Frontier",
    "FrontierRepository",
    "HashRing",
    "HeartbeatRepository",
    "OwnershipRepository",
    "OwnershipResolver",
    "Parser",
    "RateFeedbackReporter",
    "RateFeedbackSink",
    "RatePolicy",
    "RateRepository",
    "RetryBackoffSink",
    "RetryPolicy",
    "RingMembershipRepository",
    "RobotsPolicy",
    "Scheduler",
    "StatusReporter",
    "URLFingerprinter",
]
