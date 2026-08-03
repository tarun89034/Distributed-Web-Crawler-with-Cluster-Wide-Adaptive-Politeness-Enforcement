"""The :class:`SchedulingService` skeleton."""

from crawler.core.config import RateLimiterConfig
from crawler.core.interfaces import FrontierRepository, RateRepository, Scheduler


class SchedulingService:
    """Feeds rate-eligible frontier entries to the crawl loop.

    Will combine frontier state with per-domain token buckets to decide what
    to fetch next. Behaviour arrives with the scheduling milestone; this
    class currently only declares its collaborators.
    """

    def __init__(
        self,
        frontier_repository: FrontierRepository,
        rate_repository: RateRepository,
        scheduler: Scheduler,
        config: RateLimiterConfig,
    ) -> None:
        self._frontier_repository = frontier_repository
        self._rate_repository = rate_repository
        self._scheduler = scheduler
        self._config = config
