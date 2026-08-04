"""Rate policy port.

Splits *how fast a domain should be crawled* from *how that rate is
enforced*. The policy decides the number; the token bucket in the politeness
controller enforces it. Keeping them apart means an adaptive policy can be
introduced without touching the enforcement mechanism, and the enforcement
mechanism can be tested without any policy at all.
"""

from typing import Protocol

from crawler.core.models import RateFeedback
from crawler.core.value_objects import DomainName


class RatePolicy(Protocol):
    """Supplies the request rate a domain should be crawled at."""

    def current_rate(self, domain: DomainName) -> float:
        """Return the requests per second currently permitted for ``domain``.

        Must be positive: a rate of zero would mean a bucket that never
        refills, which is a block, not a rate. Implementations are expected
        to answer for any domain, including one never seen before.
        """
        ...

    def update_rate(self, domain: DomainName, feedback: RateFeedback) -> None:
        """Record an observation about ``domain`` that may change its rate.

        Whether it *does* change anything is the policy's business — a
        constant policy ignores feedback entirely. Callers should re-read
        :meth:`current_rate` afterwards rather than assume a change.
        """
        ...
