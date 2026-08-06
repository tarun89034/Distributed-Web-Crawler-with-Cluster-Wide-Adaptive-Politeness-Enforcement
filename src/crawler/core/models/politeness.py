"""Immutable views of per-domain politeness state."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType

from crawler.core.value_objects import DomainName


@dataclass(frozen=True, slots=True, kw_only=True)
class DomainPolitenessView:
    """Politeness state for one domain at a point in time.

    Attributes:
        domain: The domain described.
        available_tokens: Tokens in the bucket after refilling to the
            snapshot instant. Fractional, because refill is continuous.
        capacity: Maximum tokens the bucket holds — the burst allowance.
        requests_per_second: Configured steady-state rate for this domain.
        retry_after_until: Deadline before which the domain refuses traffic,
            or ``None`` when no deadline is in force.
        retry_backoff_until: Deadline this crawler set itself after a failed
            fetch against the domain, or ``None``. Reported apart from
            ``retry_after_until`` because the two answer different questions:
            one says the site asked to be left alone, the other says this
            crawler decided to leave it alone.
        crawl_delay_seconds: Minimum interval the host's ``robots.txt`` asks
            for between requests, or ``None`` when it asks for none.
        blocked: Whether dispatch is currently denied, for any of the reasons.
        last_dispatch_at: When this domain last released a URL, or ``None``.
        queued_dispatches: Count of dispatches this domain has been granted.
    """

    domain: DomainName
    available_tokens: float
    capacity: float
    requests_per_second: float
    retry_after_until: datetime | None
    blocked: bool
    last_dispatch_at: datetime | None
    queued_dispatches: int
    crawl_delay_seconds: float | None = None
    retry_backoff_until: datetime | None = None

    @property
    def is_retry_after_active(self) -> bool:
        """Whether a Retry-After deadline is the reason this domain is held."""
        return self.retry_after_until is not None

    @property
    def is_retry_backoff_active(self) -> bool:
        """Whether a retry backoff is holding this domain."""
        return self.retry_backoff_until is not None

    @property
    def has_crawl_delay(self) -> bool:
        """Whether this domain's host asks for an interval between requests."""
        return self.crawl_delay_seconds is not None


@dataclass(frozen=True, slots=True, kw_only=True)
class PolitenessSnapshot:
    """An immutable point-in-time view of the whole politeness engine.

    Attributes:
        taken_at: The instant the snapshot describes. Token counts are
            refilled to exactly this moment, so the view is internally
            consistent rather than smeared across the read.
        domains: One view per tracked domain, ordered by domain name.
        next_wakeup: Earliest instant at which some currently blocked domain
            becomes dispatchable, or ``None`` when nothing is blocked.
    """

    taken_at: datetime
    domains: tuple[DomainPolitenessView, ...]
    next_wakeup: datetime | None

    @property
    def domain_count(self) -> int:
        """Number of domains being tracked."""
        return len(self.domains)

    @property
    def blocked_domains(self) -> tuple[DomainName, ...]:
        """Domains currently denied dispatch, in name order."""
        return tuple(view.domain for view in self.domains if view.blocked)

    @property
    def retry_after_domains(self) -> tuple[DomainName, ...]:
        """Domains held by an explicit Retry-After deadline, in name order."""
        return tuple(view.domain for view in self.domains if view.is_retry_after_active)

    @property
    def retry_backoff_domains(self) -> tuple[DomainName, ...]:
        """Domains held by a retry backoff this crawler set, in name order."""
        return tuple(view.domain for view in self.domains if view.is_retry_backoff_active)

    @property
    def crawl_delay_domains(self) -> tuple[DomainName, ...]:
        """Domains whose host asks for an interval between requests, in name order.

        Every domain carrying a ``Crawl-delay``, not only the ones waiting on
        one right now. That is the useful figure: it says how much of the crawl
        is running under a site-imposed pace, which is a property of the sites
        being crawled rather than of this instant.
        """
        return tuple(view.domain for view in self.domains if view.has_crawl_delay)

    @property
    def token_counts(self) -> Mapping[DomainName, float]:
        """Available tokens per domain."""
        return MappingProxyType({view.domain: view.available_tokens for view in self.domains})

    @property
    def rates(self) -> Mapping[DomainName, float]:
        """Configured requests per second per domain."""
        return MappingProxyType({view.domain: view.requests_per_second for view in self.domains})

    @property
    def retry_after_deadlines(self) -> Mapping[DomainName, datetime]:
        """Active Retry-After deadlines, per domain."""
        return MappingProxyType(
            {
                view.domain: view.retry_after_until
                for view in self.domains
                if view.retry_after_until is not None
            }
        )

    def view_for(self, domain: DomainName) -> DomainPolitenessView | None:
        """Return the view for ``domain``, or ``None`` if it is not tracked."""
        for view in self.domains:
            if view.domain == domain:
                return view
        return None
