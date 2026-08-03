"""The :class:`RateState` model."""

from dataclasses import dataclass
from datetime import datetime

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
