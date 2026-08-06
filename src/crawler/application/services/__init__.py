"""Application services.

Each service declares its collaborators via constructor injection only.
"""

from crawler.application.services.crawler_service import CrawlerService
from crawler.application.services.deduplication_service import DeduplicationService
from crawler.application.services.failure_detector import FailureDetector
from crawler.application.services.failure_policy import FailurePolicy
from crawler.application.services.forwarding_service import ForwardingService
from crawler.application.services.heartbeat_publisher import HeartbeatPublisher
from crawler.application.services.membership_monitor import MembershipMonitor
from crawler.application.services.monitoring_service import MonitoringService
from crawler.application.services.ownership_rebuilder import OwnershipRebuilder
from crawler.application.services.ownership_service import OwnershipService
from crawler.application.services.recovery_coordinator import DomainSource, RecoveryCoordinator
from crawler.application.services.routing_service import RoutingService
from crawler.application.services.scheduler_service import SchedulerService

__all__ = [
    "CrawlerService",
    "DeduplicationService",
    "DomainSource",
    "FailureDetector",
    "FailurePolicy",
    "ForwardingService",
    "HeartbeatPublisher",
    "MembershipMonitor",
    "MonitoringService",
    "OwnershipRebuilder",
    "OwnershipService",
    "RecoveryCoordinator",
    "RoutingService",
    "SchedulerService",
]
