"""Rate policies.

Implements the :class:`~crawler.core.interfaces.RatePolicy` port. Only a
constant policy exists; adaptive control arrives in a later milestone and
plugs in here without the politeness controller changing.
"""

from typing import Self, final

from crawler.core.config import RateLimiterConfig
from crawler.core.exceptions import RateLimiterError
from crawler.core.models import RateFeedback
from crawler.core.value_objects import DomainName


@final
class ConstantRatePolicy:
    """Answers with one configured rate for every domain, always.

    The behaviour the crawler had before rates were a separate concern:
    ``CRAWLER_RATE_DEFAULT_RPS`` applied uniformly. Feedback is accepted and
    ignored, because a constant rate is constant by definition — that is the
    whole contract, not an omission.

    Deterministic and stateless: the same domain always yields the same
    number, regardless of call order or what has been observed.
    """

    __slots__ = ("_requests_per_second",)

    def __init__(self, requests_per_second: float) -> None:
        """Initialise the policy.

        Args:
            requests_per_second: The rate every domain receives.

        Raises:
            RateLimiterError: If the rate is not positive. A zero rate would
                describe a bucket that never refills — a block rather than a
                rate — and is rejected here rather than surfacing later as a
                domain that mysteriously never dispatches.
        """
        if requests_per_second <= 0:
            raise RateLimiterError(f"requests_per_second must be > 0, got {requests_per_second}")
        self._requests_per_second = requests_per_second

    @classmethod
    def from_config(cls, config: RateLimiterConfig) -> Self:
        """Build the policy described by ``config``."""
        return cls(config.default_requests_per_second)

    @property
    def requests_per_second(self) -> float:
        """The rate every domain receives."""
        return self._requests_per_second

    def current_rate(self, domain: DomainName) -> float:
        """Return the configured rate, the same for every ``domain``."""
        return self._requests_per_second

    def update_rate(self, domain: DomainName, feedback: RateFeedback) -> None:
        """Accept and ignore ``feedback``; this policy never varies."""

    def __repr__(self) -> str:
        return f"ConstantRatePolicy(requests_per_second={self._requests_per_second})"
