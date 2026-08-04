"""Ports of the hexagonal architecture.

Every boundary the crawler crosses — persistence, networking, hashing,
scheduling, reporting, configuration — is expressed here as a
``typing.Protocol``. The core and application layers depend only on these
protocols; concrete adapters live in ``crawler.infrastructure`` and are
wired in at the composition root. No implementations exist in this package.
"""

from crawler.core.interfaces.configuration import ConfigurationProvider
from crawler.core.interfaces.coordination import (
    HashRing,
    OwnershipResolver,
    Scheduler,
    StatusReporter,
)
from crawler.core.interfaces.crawling import Fetcher, Parser
from crawler.core.interfaces.dispatch_gate import DispatchGate
from crawler.core.interfaces.fingerprinting import URLFingerprinter
from crawler.core.interfaces.forwarding import EnvelopeRegistry, ForwardingTransport
from crawler.core.interfaces.frontier import Frontier
from crawler.core.interfaces.rate_policy import RatePolicy
from crawler.core.interfaces.repositories import (
    BloomRepository,
    FrontierRepository,
    HeartbeatRepository,
    OwnershipRepository,
    RateRepository,
    RingMembershipRepository,
)

__all__ = [
    "BloomRepository",
    "ConfigurationProvider",
    "DispatchGate",
    "EnvelopeRegistry",
    "Fetcher",
    "ForwardingTransport",
    "Frontier",
    "FrontierRepository",
    "HashRing",
    "HeartbeatRepository",
    "OwnershipRepository",
    "OwnershipResolver",
    "Parser",
    "RatePolicy",
    "RateRepository",
    "RingMembershipRepository",
    "Scheduler",
    "StatusReporter",
    "URLFingerprinter",
]
