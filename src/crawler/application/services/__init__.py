"""Application services.

Each service declares its collaborators via constructor injection only.
"""

from crawler.application.services.crawler_service import CrawlerService
from crawler.application.services.deduplication_service import DeduplicationService
from crawler.application.services.forwarding_service import ForwardingService
from crawler.application.services.heartbeat_service import HeartbeatService
from crawler.application.services.monitoring_service import MonitoringService
from crawler.application.services.ownership_service import OwnershipService
from crawler.application.services.routing_service import RoutingService
from crawler.application.services.scheduler_service import SchedulerService

__all__ = [
    "CrawlerService",
    "DeduplicationService",
    "ForwardingService",
    "HeartbeatService",
    "MonitoringService",
    "OwnershipService",
    "RoutingService",
    "SchedulerService",
]
