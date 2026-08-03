"""The :class:`QueueEntry` model."""

from dataclasses import dataclass
from datetime import datetime

from crawler.core.domain import CrawlPriority
from crawler.core.value_objects import URL


@dataclass(frozen=True, slots=True, kw_only=True)
class QueueEntry:
    """A URL waiting in the crawl frontier.

    Attributes:
        url: The URL to crawl.
        depth: Link distance from the seed URL that discovered this entry.
        discovered_at: UTC time at which the URL was first seen.
        priority: Scheduling priority within the frontier.
        parent: The URL on which this one was discovered, if any.
    """

    url: URL
    depth: int
    discovered_at: datetime
    priority: CrawlPriority = CrawlPriority.NORMAL
    parent: URL | None = None
