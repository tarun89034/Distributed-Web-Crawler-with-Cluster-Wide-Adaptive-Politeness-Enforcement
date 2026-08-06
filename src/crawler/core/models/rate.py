"""Rate-limiting models: persisted bucket state, feedback, and adaptive state."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType

from crawler.core.domain import RateOutcome
from crawler.core.value_objects import DomainName


@dataclass(frozen=True, slots=True, kw_only=True)
class RateState:
    """Snapshot of a domain's token-bucket rate limiter.

    Pure data — refill arithmetic belongs to the token bucket.

    Attributes:
        domain: The domain the bucket throttles.
        tokens: Tokens currently available to spend on requests.
        last_refill_at: UTC time of the most recent refill calculation.
    """

    domain: DomainName
    tokens: float
    last_refill_at: datetime


@dataclass(frozen=True, slots=True, kw_only=True)
class RateFeedback:
    """An observation about how a domain responded, for a rate policy.

    Deliberately carries no domain: the policy receives it alongside the
    domain it concerns, and duplicating that here would create two fields
    that could disagree.

    :attr:`outcome` is the classification a policy acts on, and the three
    fields beneath it are the evidence that classification was drawn from.
    They are optional because they are *evidence*, not premises: an
    observation assembled by hand in a test, or reported by a transport that
    has no notion of an HTTP status, is still a valid observation. A policy
    reads them to refine a decision it could already make without them —
    which is what keeps this model useful to any policy rather than shaped
    around one.

    Attributes:
        outcome: What the request implied about the domain's tolerable rate.
        observed_at: When the observation was made.
        latency_seconds: How long the request took, when known. A response
            that arrived slowly is still a response, so this never makes an
            outcome worse — it is read as a reason to stop *increasing*, on
            the grounds that a site slowing under load is telling you
            something before it starts refusing.
        status_code: The HTTP status behind :attr:`outcome`, when there was
            one. Recorded for the log line rather than for the decision: the
            outcome is the decision, and a policy that re-derived it from the
            status would be a second classifier able to disagree with the
            first.
        retry_after_seconds: The delay a ``Retry-After`` header asked for,
            when the site sent one. ``None`` means no header, which is
            emphatically not the same as a header asking for zero delay.
    """

    outcome: RateOutcome
    observed_at: datetime
    latency_seconds: float | None = None
    status_code: int | None = None
    retry_after_seconds: float | None = None

    @property
    def is_congestion(self) -> bool:
        """Whether this observation is evidence the site is struggling.

        Throttling, server errors, and timeouts all say the same thing about
        load, however differently they say it. A client error does not: a
        ``404`` means the site answered and coped.
        """
        return self.outcome in _CONGESTION

    @property
    def is_success(self) -> bool:
        """Whether the request completed and the site coped."""
        return self.outcome is RateOutcome.SUCCESS

    @property
    def has_retry_after(self) -> bool:
        """Whether the site asked, explicitly, to be left alone for a while."""
        return self.retry_after_seconds is not None


@dataclass(frozen=True, slots=True, kw_only=True)
class DomainRateState:
    """One domain's adaptive rate state, as of some instant.

    Every domain carries its own copy of all of this, and nothing here is
    shared or aggregated. That is the point: two sites have nothing to do
    with each other, and a rate learned from one is not evidence about the
    other. See the *Adaptive rate control* section of the architecture
    document for why a global rate would be wrong in both directions.

    Immutable, like every other snapshot in the codebase: a state is read to
    be logged, compared with the next one, or rendered, and a view that
    refreshed itself would make "what changed" unanswerable.

    Attributes:
        domain: The site this describes.
        requests_per_second: The rate currently permitted.
        burst_capacity: Tokens the domain's bucket may accumulate. Recorded
            so one object describes the domain completely, and deliberately
            *not* adjusted by the controller — capacity says how bursty
            enforcement is willing to be, which is a property of the
            mechanism rather than of what the site has been observed to
            tolerate. Adapting it as well would make two dials chase one
            signal.
        consecutive_successes: Successful, prompt responses since the last
            reset. Reset by any adjustment and by a slow response, because
            the count exists to establish that a rate is *sustainably* safe
            and one good response after a bad one establishes nothing.
        consecutive_failures: Congestion signals in a row. Reset by any
            success. Reported rather than acted on — the decrease happens on
            the first signal, not the *n*th — so this measures how long a
            site has been unhappy, which is what says whether backing off is
            working.
        last_adjusted_at: When the rate last moved, or ``None`` if it never
            has. The figure that reveals oscillation: a domain adjusting
            every few seconds is hunting, not converging.
        increases: How many additive increases this domain has taken.
        decreases: How many multiplicative decreases this domain has taken.
        observations: How many pieces of feedback have been recorded.
        retry_after_until: Deadline the site asked to be left alone until, as
            last reported to this state, or ``None``. Recorded here for
            reporting; the deadline is *enforced* by the politeness gate, and
            this is a copy of what was seen rather than a second authority.
    """

    domain: DomainName
    requests_per_second: float
    burst_capacity: int
    consecutive_successes: int = 0
    consecutive_failures: int = 0
    last_adjusted_at: datetime | None = None
    increases: int = 0
    decreases: int = 0
    observations: int = 0
    retry_after_until: datetime | None = None

    @property
    def has_adjusted(self) -> bool:
        """Whether this domain's rate has ever moved from its starting value."""
        return self.last_adjusted_at is not None

    @property
    def adjustments(self) -> int:
        """How many times the rate has moved, in either direction."""
        return self.increases + self.decreases

    @property
    def is_backing_off(self) -> bool:
        """Whether the most recent evidence was congestion."""
        return self.consecutive_failures > 0

    def seconds_since_adjustment(self, at: datetime) -> float | None:
        """Return how long the rate has held, as of ``at``.

        Takes the instant rather than reading a clock, so a state reports the
        same figure however often it is asked and whoever asks it.
        """
        if self.last_adjusted_at is None:
            return None
        return (at - self.last_adjusted_at).total_seconds()


@dataclass(frozen=True, slots=True, kw_only=True)
class RateSnapshot:
    """An immutable view of every domain the adaptive controller tracks.

    The read model for adaptive control, and the counterpart to
    :class:`~crawler.core.models.PolitenessSnapshot`: that one reports what
    enforcement is currently doing, this one reports what the policy has
    concluded should be enforced. Keeping them apart is the same split the
    port draws — deciding a rate and enforcing it are different jobs.

    Attributes:
        taken_at: The instant this describes.
        domains: One state per tracked domain, in domain order.
        minimum_rate: The floor no domain is taken below.
        maximum_rate: The ceiling no domain is taken above.
    """

    taken_at: datetime
    domains: Mapping[DomainName, DomainRateState]
    minimum_rate: float
    maximum_rate: float

    def __post_init__(self) -> None:
        # Sorted and wrapped so iteration is deterministic and the snapshot
        # is immutable whatever the caller passed in, rather than by
        # convention — the same treatment every other snapshot here gets.
        ordered = {domain: self.domains[domain] for domain in sorted(self.domains, key=_by_value)}
        object.__setattr__(self, "domains", MappingProxyType(ordered))

    @property
    def tracked_domains(self) -> tuple[DomainName, ...]:
        """Every domain with adaptive state, in domain order."""
        return tuple(self.domains)

    @property
    def domain_count(self) -> int:
        """How many domains are tracked."""
        return len(self.domains)

    @property
    def mean_rate(self) -> float | None:
        """Average permitted rate across tracked domains, or ``None`` if none.

        A blunt figure by design: it says whether the cluster as a whole is
        crawling faster or slower than it was, and nothing about any
        particular site. Per-domain rates are the ones worth acting on.
        """
        if not self.domains:
            return None
        return sum(state.requests_per_second for state in self.domains.values()) / len(self.domains)

    @property
    def backing_off(self) -> tuple[DomainName, ...]:
        """Domains whose most recent evidence was congestion, in domain order."""
        return tuple(domain for domain, state in self.domains.items() if state.is_backing_off)

    @property
    def at_minimum(self) -> tuple[DomainName, ...]:
        """Domains held at the floor, in domain order.

        Worth watching: a domain pinned here is one the crawler has backed
        off from as far as it is allowed to, and is the signal that the floor
        is either correctly protective or set too high for that site.
        """
        return tuple(
            domain
            for domain, state in self.domains.items()
            if state.requests_per_second <= self.minimum_rate
        )

    def state_for(self, domain: DomainName) -> DomainRateState | None:
        """Return ``domain``'s state, or ``None`` if it is not tracked."""
        return self.domains.get(domain)


#: Outcomes that say the site is under strain, however differently they say
#: it. ``CLIENT_ERROR`` is deliberately absent — a ``404`` is evidence the
#: site is coping, and a crawl that hit a wave of them would otherwise slow
#: itself down for no reason.
_CONGESTION: frozenset[RateOutcome] = frozenset(
    {RateOutcome.THROTTLED, RateOutcome.SERVER_ERROR, RateOutcome.TIMEOUT}
)


def _by_value(domain: DomainName) -> str:
    """Sort key giving a snapshot a deterministic domain order."""
    return domain.value
