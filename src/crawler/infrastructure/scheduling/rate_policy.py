"""Rate policies.

Both implement the :class:`~crawler.core.interfaces.RatePolicy` port, and
that port is the only thing anything downstream knows about them. Swapping
:class:`ConstantRatePolicy` for :class:`AdaptiveRatePolicy` changed no line
of the politeness controller, the scheduler, or the frontier — which was the
point of putting a port here before there was a second implementation to put
behind it.
"""

from typing import Self, final

from crawler.core.clock import Clock
from crawler.core.config import RateLimiterConfig
from crawler.core.exceptions import RateLimiterError
from crawler.core.models import DomainRateState, RateFeedback, RateSnapshot
from crawler.core.value_objects import DomainName
from crawler.infrastructure.scheduling.rate_control import RateController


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


@final
class AdaptiveRatePolicy:
    """Answers with whatever rate each domain has been observed to tolerate.

    A thin adapter over :class:`RateController`, and deliberately thin. The
    port is two methods with fixed signatures; the controller is a state
    machine with bounds, counters, snapshots, and an operational reset. Those
    are different surfaces with different rates of change, and fusing them
    would mean either widening the port every time the controller grew a
    capability, or hiding a capability behind a port that had no room for it.

    So this class contains no arithmetic at all. It exists to say "the
    controller satisfies ``RatePolicy``" in a way that mypy checks, and to
    give the composition root one object to hand to the politeness
    controller. Everything interesting is one call away, in
    :attr:`controller`.

    The consequence worth stating: **the politeness controller, the
    scheduler, and the frontier are all unchanged by this milestone.**
    ``PolitenessController.record_feedback`` already forwarded feedback to a
    policy and re-synced the bucket when the answer moved; with the constant
    policy the answer never moved, and that was the only difference.
    """

    __slots__ = ("_controller",)

    def __init__(self, controller: RateController) -> None:
        """Initialise the policy over an existing controller.

        Args:
            controller: The AIMD engine. Injected rather than constructed
                here so the composition root can hand the *same* instance to
                a status surface — two controllers would be two sets of
                learned rates, and the one being reported would not be the
                one being enforced.
        """
        self._controller = controller

    @classmethod
    def from_config(cls, config: RateLimiterConfig, *, clock: Clock | None = None) -> Self:
        """Build a policy and its controller from ``config``."""
        return cls(RateController(config, clock=clock))

    @property
    def controller(self) -> RateController:
        """The AIMD engine behind this policy."""
        return self._controller

    def current_rate(self, domain: DomainName) -> float:
        """Return the rate currently permitted for ``domain``."""
        return self._controller.current_rate(domain)

    def update_rate(self, domain: DomainName, feedback: RateFeedback) -> None:
        """Record ``feedback`` about ``domain``, which may move its rate.

        The port returns nothing by contract, so the caller re-reads
        :meth:`current_rate` — which is exactly what
        ``PolitenessController.record_feedback`` already did before any of
        this existed.
        """
        self._controller.record(domain, feedback)

    def state_for(self, domain: DomainName) -> DomainRateState | None:
        """Return what has been learned about ``domain``, or ``None``."""
        return self._controller.state_for(domain)

    def snapshot(self) -> RateSnapshot:
        """Return an immutable view of every domain being adapted."""
        return self._controller.snapshot()

    def __repr__(self) -> str:
        return f"AdaptiveRatePolicy({self._controller!r})"
