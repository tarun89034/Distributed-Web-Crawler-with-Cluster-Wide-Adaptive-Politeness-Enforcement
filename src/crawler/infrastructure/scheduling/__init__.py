"""Scheduling adapters.

Holds the in-memory :class:`~crawler.core.interfaces.Frontier`
implementation and the :class:`~crawler.core.interfaces.DispatchGate`
implementations that decide whether a chosen URL may go out yet.
"""

from crawler.infrastructure.scheduling.crawl_loop import (
    DEFAULT_IDLE_POLL_SECONDS,
    MAX_IDLE_WAIT_SECONDS,
    CrawlIteration,
    CrawlLoop,
)
from crawler.infrastructure.scheduling.durable_frontier import DurableFrontier
from crawler.infrastructure.scheduling.gates import AllowAllDispatchGate
from crawler.infrastructure.scheduling.heartbeat_scheduler import (
    HeartbeatScheduler,
    ScheduledTask,
)
from crawler.infrastructure.scheduling.local_frontier import LocalFrontier
from crawler.infrastructure.scheduling.politeness import (
    REASON_CRAWL_DELAY,
    REASON_RATE_LIMITED,
    REASON_RETRY_AFTER,
    REASON_RETRY_BACKOFF,
    DomainPolitenessState,
    PolitenessController,
)
from crawler.infrastructure.scheduling.rate_control import RateController
from crawler.infrastructure.scheduling.rate_feedback import RateFeedbackProcessor
from crawler.infrastructure.scheduling.rate_policy import (
    AdaptiveRatePolicy,
    ConstantRatePolicy,
)
from crawler.infrastructure.scheduling.retry import ExponentialBackoffRetryPolicy
from crawler.infrastructure.scheduling.token_bucket import TokenBucket

__all__ = [
    "DEFAULT_IDLE_POLL_SECONDS",
    "MAX_IDLE_WAIT_SECONDS",
    "REASON_CRAWL_DELAY",
    "REASON_RATE_LIMITED",
    "REASON_RETRY_AFTER",
    "REASON_RETRY_BACKOFF",
    "AdaptiveRatePolicy",
    "AllowAllDispatchGate",
    "ConstantRatePolicy",
    "CrawlIteration",
    "CrawlLoop",
    "DomainPolitenessState",
    "DurableFrontier",
    "ExponentialBackoffRetryPolicy",
    "HeartbeatScheduler",
    "LocalFrontier",
    "PolitenessController",
    "RateController",
    "RateFeedbackProcessor",
    "ScheduledTask",
    "TokenBucket",
]
