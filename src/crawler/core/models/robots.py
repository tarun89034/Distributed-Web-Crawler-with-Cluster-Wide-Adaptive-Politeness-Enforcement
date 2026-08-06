"""Models describing what a host's ``robots.txt`` said, and what it means here.

Three records with three different jobs, kept apart on purpose.

:class:`RobotsRules` is the **fact**: what one host published, as parsed, with
no reference to any particular URL. :class:`RobotsVerdict` is the **decision**
about one URL, in chapter 6's sense of a Report — generated output describing a
choice already taken, which nothing reads back. :class:`RobotsSnapshot` is the
**observation**: an immutable view of the policy's own counters at an instant.

None of them matches a path against a pattern. Matching is the Robots
Exclusion Protocol's algorithm, and algorithms live behind ports in
infrastructure — beside consistent hashing and the token bucket, not in the
domain model that records their inputs and outputs.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from types import MappingProxyType
from typing import Final

from crawler.core.domain import RobotsStatus
from crawler.core.value_objects import URL

#: Reason on a verdict that permits a fetch outright.
ALLOWED: Final = "allowed"

#: Reason on a verdict denied by a ``Disallow`` rule.
REASON_DISALLOWED: Final = "robots-disallowed"

#: Reason on a verdict denied because ``robots.txt`` could not be retrieved.
REASON_UNREACHABLE: Final = "robots-unreachable"


@dataclass(frozen=True, slots=True, kw_only=True)
class RobotsRule:
    """One ``Allow`` or ``Disallow`` line applying to this crawler.

    Attributes:
        pattern: The path pattern exactly as published, ``*`` and ``$``
            included. Kept raw rather than pre-translated so a verdict can
            name the line an operator will find in the file.
        allow: Whether the line grants access. ``False`` is a ``Disallow``.

    Note that a rule carries no compiled matcher. Two rules that read the same
    are the same rule, which is what makes this comparable and hashable, and
    a compiled pattern in a frozen model would be neither.
    """

    pattern: str
    allow: bool

    @property
    def specificity(self) -> int:
        """Length of the pattern, which is how ties between rules are broken.

        RFC 9309 §2.2.2 gives precedence to the most specific match, measured
        in characters of the pattern. ``Allow: /a/b`` therefore beats
        ``Disallow: /a`` for ``/a/b/c``, which is what lets a site carve an
        exception out of a broad exclusion.
        """
        return len(self.pattern)

    def __str__(self) -> str:
        return f"{'Allow' if self.allow else 'Disallow'}: {self.pattern}"


@dataclass(frozen=True, slots=True, kw_only=True)
class RobotsRules:
    """The rules one host published, as they apply to this crawler.

    Already narrowed to the ``User-agent`` group that matches this crawler:
    group selection happens once, at parse time, so nothing downstream has to
    re-decide which lines are addressed to it.

    Attributes:
        origin: Scheme, host, and non-default port — ``https://example.com``.
            The unit ``robots.txt`` is published per, which is *not* the unit
            of ownership: one host may serve two origins, and both land on the
            same node because the ring keys on the host alone.
        status: Where these rules came from. A ``MISSING`` or ``UNREACHABLE``
            ruleset carries no rules at all; what it permits is decided by the
            policy holding it, not here.
        rules: Every applicable line, in the order published.
        crawl_delay_seconds: Seconds the host asks between requests, or
            ``None`` when it asks for nothing.
        fetched_at: When the retrieval that produced this completed.
        expires_at: When it stops being usable and the host is asked again.
    """

    origin: str
    status: RobotsStatus
    rules: tuple[RobotsRule, ...] = ()
    crawl_delay_seconds: float | None = None
    fetched_at: datetime
    expires_at: datetime

    @property
    def is_empty(self) -> bool:
        """Whether no rule applies to this crawler at all."""
        return not self.rules

    @property
    def rule_count(self) -> int:
        """How many lines apply to this crawler."""
        return len(self.rules)

    def expired_at(self, now: datetime) -> bool:
        """Return whether these rules have stopped being usable by ``now``."""
        return now >= self.expires_at


@dataclass(frozen=True, slots=True, kw_only=True)
class RobotsVerdict:
    """Whether one URL may be fetched, and why.

    Attributes:
        url: The URL the question was asked about.
        allowed: Whether the crawler may fetch it.
        reason: Why, in a token suitable for a metric label or a log field.
        status: Where the rules behind this decision came from.
        crawl_delay_seconds: What the host asks between requests, or ``None``.
            Present on a denying verdict too: a host that publishes a delay
            asks for it across the paths it permits, and the crawler learns
            the figure whichever path it happened to ask about first.
        matched_rule: The line that decided a denial, for an operator who has
            to explain to someone why their site is not being crawled.
        from_cache: Whether this was answered without contacting the host.
            Exists for the benchmark and the cache-behaviour tests; nothing in
            the crawl path reads it.
    """

    url: URL
    allowed: bool
    reason: str
    status: RobotsStatus
    crawl_delay_seconds: float | None = None
    matched_rule: str | None = None
    from_cache: bool = False

    @classmethod
    def allow(
        cls,
        url: URL,
        *,
        status: RobotsStatus,
        crawl_delay_seconds: float | None = None,
        matched_rule: str | None = None,
        from_cache: bool = False,
    ) -> "RobotsVerdict":
        """Return a verdict permitting ``url``."""
        return cls(
            url=url,
            allowed=True,
            reason=ALLOWED,
            status=status,
            crawl_delay_seconds=crawl_delay_seconds,
            matched_rule=matched_rule,
            from_cache=from_cache,
        )

    @classmethod
    def deny(
        cls,
        url: URL,
        *,
        reason: str,
        status: RobotsStatus,
        crawl_delay_seconds: float | None = None,
        matched_rule: str | None = None,
        from_cache: bool = False,
    ) -> "RobotsVerdict":
        """Return a verdict refusing ``url``."""
        return cls(
            url=url,
            allowed=False,
            reason=reason,
            status=status,
            crawl_delay_seconds=crawl_delay_seconds,
            matched_rule=matched_rule,
            from_cache=from_cache,
        )

    def summary(self) -> str:
        """Return a one-line rendering, for a log or a terminal."""
        decision = "allowed" if self.allowed else "denied"
        rule = f" by {self.matched_rule}" if self.matched_rule is not None else ""
        return f"{decision}: {self.url.value} ({self.reason}{rule}, {self.status.value})"


@dataclass(frozen=True, slots=True, kw_only=True)
class RobotsSnapshot:
    """What the robots policy has done since this node started.

    Every figure but :attr:`cached_origins` is cumulative and monotonic, which
    is what makes them safe to expose as counters: a scraper differentiates
    them and picks its own window.

    Attributes:
        evaluations: URLs the policy has been asked about.
        allowed: Of those, the ones permitted.
        denied: Of those, the ones refused.
        cache_hits: Evaluations answered from rules already held.
        cache_misses: Evaluations that had to retrieve ``robots.txt``.
        fetches: Retrievals actually issued. Below ``cache_misses`` whenever
            concurrent workers collapsed onto one in-flight request, which is
            the single-flight guarantee made visible.
        fetch_failures: Retrievals that produced no usable rules.
        cached_origins: Origins whose rules are held right now. The one gauge
            here, and the only figure that can go down.
        evictions: Origins dropped to stay inside the cache bound.
    """

    evaluations: int = 0
    allowed: int = 0
    denied: int = 0
    cache_hits: int = 0
    cache_misses: int = 0
    fetches: int = 0
    fetch_failures: int = 0
    cached_origins: int = 0
    evictions: int = 0
    crawl_delays: Mapping[str, float] = field(default_factory=dict)

    def __post_init__(self) -> None:
        # Wrapping on construction means the snapshot is immutable whatever
        # the caller passed in, rather than immutable by convention.
        object.__setattr__(self, "crawl_delays", MappingProxyType(dict(self.crawl_delays)))

    @property
    def hit_ratio(self) -> float | None:
        """Fraction of evaluations answered from cache, or ``None`` if none ran.

        The figure that says whether the cache is doing its job. A crawl
        confined to a few hosts should converge on 1.0; one spread across
        thousands will not, and that is the TTL and the size bound working as
        configured rather than a fault.
        """
        total = self.cache_hits + self.cache_misses
        if total == 0:
            return None
        return self.cache_hits / total

    @property
    def origins_with_crawl_delay(self) -> int:
        """How many held origins ask for a delay between requests."""
        return len(self.crawl_delays)
