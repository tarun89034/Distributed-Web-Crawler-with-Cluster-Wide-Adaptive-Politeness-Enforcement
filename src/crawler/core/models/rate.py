"""Rate-limiting models: persisted bucket state and rate feedback."""

from dataclasses import dataclass
from datetime import datetime

from crawler.core.domain import RateOutcome
from crawler.core.value_objects import DomainName


@dataclass(frozen=True, slots=True, kw_only=True)
class RateState:
    """Snapshot of a domain's token-bucket rate limiter.

    Pure data — refill arithmetic belongs to the rate-limiting milestone.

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

    Nothing produces feedback yet — fetching arrives in a later milestone.
    The type exists so the policy boundary has a stable shape now.

    Attributes:
        outcome: What the request implied about the domain's tolerable rate.
        observed_at: When the observation was made.
    """

    outcome: RateOutcome
    observed_at: datetime
