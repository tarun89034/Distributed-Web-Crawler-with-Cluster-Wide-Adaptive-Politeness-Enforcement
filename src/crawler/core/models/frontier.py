"""Frontier models: queued work and the frontier's own metrics view."""

from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import datetime
from types import MappingProxyType

from crawler.core.domain import CrawlPriority
from crawler.core.exceptions import ValidationError
from crawler.core.value_objects import URL, DomainName


@dataclass(frozen=True, slots=True, kw_only=True)
class QueueEntry:
    """A URL waiting in the crawl frontier.

    Attributes:
        url: The URL to crawl.
        depth: Link distance from the seed URL that discovered this entry.
        discovered_at: UTC time at which the URL was first seen.
        priority: Scheduling priority within the frontier.
        parent: The URL on which this one was discovered, if any.
        attempt: Which fetch attempt this entry represents, 1-based. Carried
            **on the entry** rather than in a table beside the frontier, and
            that is the whole of the retry milestone's state design. A queued
            entry is the only thing that survives a restart, so a count held
            anywhere else would reset on recovery and let a permanently
            unreachable host be retried from scratch forever. It also keeps
            the count bounded by construction: there is exactly one per queued
            URL, and it disappears when the URL does.

    Raises:
        ValidationError: If ``attempt`` is below 1.
    """

    url: URL
    depth: int
    discovered_at: datetime
    priority: CrawlPriority = CrawlPriority.NORMAL
    parent: URL | None = None
    attempt: int = 1

    def __post_init__(self) -> None:
        if self.attempt < 1:
            raise ValidationError(f"attempt must be >= 1, got {self.attempt}")

    @property
    def is_retry(self) -> bool:
        """Whether this entry has already been attempted at least once."""
        return self.attempt > 1

    def for_retry(self) -> "QueueEntry":
        """Return this entry as its next attempt.

        Everything else is preserved deliberately. ``discovered_at`` still
        records when the URL was *first* seen, so queue-age metrics keep
        measuring the thing they were built to measure rather than resetting
        each time a host times out. ``priority`` is unchanged because
        promoting a retry would let one failing domain crowd out healthy work,
        and demoting one would bury a URL that is probably fine.
        """
        return replace(self, attempt=self.attempt + 1)

    @property
    def domain(self) -> DomainName:
        """The domain this entry belongs to, derived from :attr:`url`.

        Computed rather than stored: a second field would be redundant state
        that could drift from the URL, and the entry must stay immutable.
        Callers that read this per dispatch should hold the result — see
        :class:`~crawler.core.models.DispatchCandidate`, which carries it
        alongside the entry so the scheduling path parses each URL once.
        """
        return self.url.domain


@dataclass(frozen=True, slots=True, kw_only=True)
class FrontierSnapshot:
    """An immutable point-in-time metrics view of a frontier.

    Ages are measured from when an entry was *enqueued*, not when it was
    discovered: queue latency is the thing worth watching, and a URL can be
    discovered long before it reaches a frontier.

    Attributes:
        depth: Total number of queued entries.
        counts_by_priority: Entry count per base priority. Priorities with no
            entries are present with a count of ``0``, so consumers never
            have to guard a missing key.
        oldest_entry_age_seconds: Time the longest-waiting entry has been
            queued, or ``None`` when the frontier is empty.
        newest_entry_age_seconds: Time the most recently queued entry has
            been waiting, or ``None`` when the frontier is empty.
        capacity: Configured maximum size, for reading depth as a fraction.
    """

    depth: int
    counts_by_priority: Mapping[CrawlPriority, int]
    oldest_entry_age_seconds: float | None
    newest_entry_age_seconds: float | None
    capacity: int

    def __post_init__(self) -> None:
        # Wrapping on construction means the snapshot is immutable whatever
        # the caller passed in, rather than immutable by convention.
        object.__setattr__(
            self, "counts_by_priority", MappingProxyType(dict(self.counts_by_priority))
        )

    def count_for(self, priority: CrawlPriority) -> int:
        """Return the number of queued entries at ``priority``."""
        return self.counts_by_priority.get(priority, 0)

    @property
    def is_empty(self) -> bool:
        """Whether the frontier held no entries when this was taken."""
        return self.depth == 0

    @property
    def utilisation(self) -> float:
        """Depth as a fraction of capacity, in ``[0.0, 1.0]``."""
        return self.depth / self.capacity if self.capacity else 0.0
