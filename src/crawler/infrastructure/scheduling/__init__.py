"""Scheduling adapters.

Holds the in-memory :class:`~crawler.core.interfaces.Frontier`
implementation and the :class:`~crawler.core.interfaces.DispatchGate`
implementations that decide whether a chosen URL may go out yet.
"""

from crawler.infrastructure.scheduling.gates import AllowAllDispatchGate
from crawler.infrastructure.scheduling.heartbeat_scheduler import (
    HeartbeatScheduler,
    ScheduledTask,
)
from crawler.infrastructure.scheduling.local_frontier import LocalFrontier
from crawler.infrastructure.scheduling.politeness import (
    REASON_RATE_LIMITED,
    REASON_RETRY_AFTER,
    DomainPolitenessState,
    PolitenessController,
)
from crawler.infrastructure.scheduling.rate_policy import ConstantRatePolicy
from crawler.infrastructure.scheduling.token_bucket import TokenBucket

__all__ = [
    "REASON_RATE_LIMITED",
    "REASON_RETRY_AFTER",
    "AllowAllDispatchGate",
    "ConstantRatePolicy",
    "DomainPolitenessState",
    "HeartbeatScheduler",
    "LocalFrontier",
    "PolitenessController",
    "ScheduledTask",
    "TokenBucket",
]
