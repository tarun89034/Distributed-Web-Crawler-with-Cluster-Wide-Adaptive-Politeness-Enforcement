"""The :class:`CrawlerService` skeleton."""

from crawler.core.config import CrawlerConfig
from crawler.core.interfaces import BloomRepository, Fetcher, FrontierRepository, Parser


class CrawlerService:
    """Drives the fetch → parse → enqueue cycle for owned domains.

    Behaviour arrives with the fetching and parsing milestones; this class
    currently only declares its collaborators.
    """

    def __init__(
        self,
        fetcher: Fetcher,
        parser: Parser,
        frontier_repository: FrontierRepository,
        bloom_repository: BloomRepository,
        config: CrawlerConfig,
    ) -> None:
        self._fetcher = fetcher
        self._parser = parser
        self._frontier_repository = frontier_repository
        self._bloom_repository = bloom_repository
        self._config = config
