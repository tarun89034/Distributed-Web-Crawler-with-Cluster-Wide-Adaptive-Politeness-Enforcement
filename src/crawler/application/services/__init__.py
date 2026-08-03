"""Application services.

Each service declares its collaborators via constructor injection only;
behaviour arrives in later milestones.
"""

from crawler.application.services.crawler_service import CrawlerService
from crawler.application.services.heartbeat_service import HeartbeatService
from crawler.application.services.monitoring_service import MonitoringService
from crawler.application.services.ownership_service import OwnershipService
from crawler.application.services.scheduling_service import SchedulingService

__all__ = [
    "CrawlerService",
    "HeartbeatService",
    "MonitoringService",
    "OwnershipService",
    "SchedulingService",
]
