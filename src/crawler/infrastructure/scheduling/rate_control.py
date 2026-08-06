"""The :class:`RateController` — additive increase, multiplicative decrease.

The arithmetic of adaptive crawling, and nothing else. It holds one
independent state per domain, applies AIMD to it as observations arrive, and
answers what rate each domain should currently be crawled at. It performs no
I/O, enforces nothing, and never decides *when* a request may go out — that
is the token bucket's job, one layer away, and the separation is what lets
this be tested exhaustively with no clock running and no sockets open.
"""

from datetime import datetime, timedelta
from typing import Final, final

from crawler.core.clock import Clock, system_clock
from crawler.core.config import RateLimiterConfig
from crawler.core.domain import RateOutcome
from crawler.core.events import RateDecreased, RateIncreased, RetryAfterApplied
from crawler.core.exceptions import RateLimiterError
from crawler.core.logging import get_logger
from crawler.core.models import DomainRateState, RateFeedback, RateSnapshot
from crawler.core.value_objects import DomainName

_logger = get_logger(__name__)

#: Rates are compared after rounding to this many decimals. Floating-point
#: addition of a step like 0.1 does not land on the value a reader expects,
#: and an unrounded comparison would report a "change" from 0.30000000000004
#: to 0.3 — a rate that moved by nothing, logged as if it had moved.
_RATE_DECIMALS: Final = 9


class _DomainState:
    """Mutable per-domain state. The immutable view is :class:`DomainRateState`.

    Mutable because it is updated on every observation and there may be tens
    of thousands of domains; allocating a frozen replacement per response
    would make the hot path allocate for no benefit anyone can observe.
    Nothing outside this module sees it — :meth:`RateController.state_for`
    hands out the frozen projection instead.
    """

    __slots__ = (
        "burst_capacity",
        "consecutive_failures",
        "consecutive_successes",
        "decreases",
        "domain",
        "increases",
        "last_adjusted_at",
        "observations",
        "rate",
        "retry_after_until",
    )

    def __init__(self, domain: DomainName, rate: float, burst_capacity: int) -> None:
        self.domain = domain
        self.rate = rate
        self.burst_capacity = burst_capacity
        self.consecutive_successes = 0
        self.consecutive_failures = 0
        self.last_adjusted_at: datetime | None = None
        self.increases = 0
        self.decreases = 0
        self.observations = 0
        self.retry_after_until: datetime | None = None

    def view(self) -> DomainRateState:
        """Return the immutable projection of this state."""
        return DomainRateState(
            domain=self.domain,
            requests_per_second=self.rate,
            burst_capacity=self.burst_capacity,
            consecutive_successes=self.consecutive_successes,
            consecutive_failures=self.consecutive_failures,
            last_adjusted_at=self.last_adjusted_at,
            increases=self.increases,
            decreases=self.decreases,
            observations=self.observations,
            retry_after_until=self.retry_after_until,
        )


@final
class RateController:
    """Learns, per domain, how fast that domain tolerates being crawled.

    **Why AIMD.** The crawler cannot know what rate a site will accept. It
    can only find out by trying, and the two ways of being wrong are not
    equally bad: crawling too slowly costs the crawler time, while crawling
    too fast costs the *site* — and gets the crawler blocked. So the scheme
    has to probe cautiously and retreat quickly, and that asymmetry is
    exactly what additive-increase/multiplicative-decrease encodes. It is the
    same reasoning, and the same algorithm, that TCP congestion control
    reached for the same reason: a shared resource whose capacity is unknown,
    unannounced, and changing.

    The alternatives fail in ways worth naming:

    ===========================  ==========================================
    Fixed rate                   Cannot be right for two sites at once. Set
                                 for the weakest, and the strong sites are
                                 crawled at a fraction of what they would
                                 happily serve.
    Multiplicative increase      Doubles past the limit before noticing,
                                 so every probe overshoots by up to 100%
                                 and the overshoot lands on the site.
    Additive decrease            Sheds load slower than the site is being
                                 harmed by it. A site that is failing needs
                                 relief now, not in twenty requests' time.
    **AIMD**                     Probes by a small step, retreats by a
                                 factor. Converges on a sawtooth just under
                                 the site's tolerance, and every excursion
                                 above it is one step tall and one
                                 observation long.
    ===========================  ==========================================

    **Why every domain is independent.** A rate is a fact about one site's
    infrastructure — its capacity, its rate limiter, how much of it the
    crawler is already using. None of that transfers. Two sites sharing a
    learned rate would be wrong in both directions at once: the strong one
    throttled to protect the weak one, and the weak one hammered because the
    strong one coped. Worse, the sharing would make the two *interact*: a
    503 storm on one site would slow crawling of every other, turning one
    site's bad afternoon into a cluster-wide slowdown with no visible cause.
    So state is keyed by domain and never aggregated; the only shared values
    are the configured bounds, which are policy rather than observation.

    **What it deliberately does not do.** It does not predict, model, or
    extrapolate. There is no smoothing, no moving average, no attempt to
    guess where a site's limit is from the shape of past responses. Every
    decision is a function of the current rate and the observation just
    received. That is a real constraint and it is chosen: a scheme whose
    behaviour cannot be read off a table is a scheme nobody can predict at
    3am, and prediction buys convergence speed at the cost of being
    inexplicable when it converges somewhere wrong.
    """

    __slots__ = (
        "_clock",
        "_config",
        "_decrease_multiplier",
        "_increase_step",
        "_maximum",
        "_minimum",
        "_starting_rate",
        "_states",
        "_successes_before_increase",
    )

    def __init__(self, config: RateLimiterConfig, *, clock: Clock | None = None) -> None:
        """Initialise the controller.

        Args:
            config: Bounds, step, multiplier, and the rate a newly seen
                domain starts at. Already validated — in particular the
                multiplier is in ``(0, 1)``, so a "decrease" cannot fail to
                decrease.
            clock: Source of adjustment timestamps. Injected, never read from
                the system clock, so the whole convergence suite runs on a
                timeline the tests control.

        Raises:
            RateLimiterError: If the configured starting rate falls outside
                ``[minimum, maximum]``. Clamping it silently would mean a
                deployment's stated default was quietly not the default, and
                the first observation would appear to move a rate that had
                already been moved before anything was observed.
        """
        starting = config.default_requests_per_second
        if not config.minimum_requests_per_second <= starting <= config.maximum_requests_per_second:
            raise RateLimiterError(
                f"default_requests_per_second {starting} is outside the adaptive range "
                f"[{config.minimum_requests_per_second}, "
                f"{config.maximum_requests_per_second}]"
            )
        self._config = config
        self._clock = clock if clock is not None else system_clock
        self._minimum = config.minimum_requests_per_second
        self._maximum = config.maximum_requests_per_second
        self._increase_step = config.increase_step
        self._decrease_multiplier = config.decrease_multiplier
        self._successes_before_increase = config.successes_before_increase
        self._starting_rate = starting
        self._states: dict[DomainName, _DomainState] = {}

    @property
    def minimum_rate(self) -> float:
        """The floor no domain is taken below."""
        return self._minimum

    @property
    def maximum_rate(self) -> float:
        """The ceiling no domain is taken above."""
        return self._maximum

    @property
    def starting_rate(self) -> float:
        """The rate a newly seen domain begins at."""
        return self._starting_rate

    @property
    def tracked_domains(self) -> int:
        """How many domains currently have adaptive state."""
        return len(self._states)

    def current_rate(self, domain: DomainName) -> float:
        """Return the rate ``domain`` should currently be crawled at.

        Answers for a domain never seen before, with the configured starting
        rate, and **creates no state to do it**. A crawler asks this on the
        way to every request; allocating on a read would make the number of
        domains the crawler has merely *considered* a memory cost, when what
        should cost memory is the domains it has actually learned something
        about.
        """
        state = self._states.get(domain)
        return self._starting_rate if state is None else state.rate

    def record(self, domain: DomainName, feedback: RateFeedback) -> float:
        """Apply ``feedback`` to ``domain`` and return its resulting rate.

        The whole decision, in one place:

        ==========================  =============================================
        Observation                 Effect
        ==========================  =============================================
        ``Retry-After`` present     Immediate multiplicative decrease, whatever
                                    the outcome says. The site asked in words.
        Throttled / 5xx / timeout   Immediate multiplicative decrease.
        Success, prompt             Success run advances; increase at the
                                    threshold.
        Success, slow               Success run **resets**. No decrease.
        Client error (``404``)      Nothing at all. Not a rate signal.
        ==========================  =============================================

        Two of those rows are worth dwelling on, because they are where an
        obvious implementation would go wrong.

        **A slow success resets the run rather than causing a decrease.** A
        site that is answering, correctly, but taking its time is under
        strain that has not yet become refusal. Backing off on latency alone
        would make the crawler's rate a function of the site's ordinary
        response time — a site that is simply slow would be crawled at the
        floor forever despite never once complaining. Declining to *increase*
        gets the caution without the false positive.

        **A client error changes nothing, and does not break the run.** A
        ``404`` is a site coping perfectly with a request for something that
        is not there. Counting it as failure would have a crawl of a site
        with many dead links throttle itself; counting it as success would
        have a wall of 404s argue for crawling harder. It is not evidence
        about rate in either direction, so it is not treated as any.

        Raises:
            RateLimiterError: If the feedback carries a negative
                ``Retry-After``. Checked before anything is recorded, so a
                malformed observation leaves no trace rather than a
                half-applied one.
        """
        if feedback.retry_after_seconds is not None and feedback.retry_after_seconds < 0:
            raise RateLimiterError(
                f"retry-after seconds for {domain.value} must be >= 0, "
                f"got {feedback.retry_after_seconds}"
            )
        state = self._state_for(domain)
        state.observations += 1

        if feedback.retry_after_seconds is not None:
            return self._apply_retry_after(state, feedback, feedback.retry_after_seconds)
        if feedback.is_congestion:
            return self._decrease(state, feedback.outcome)
        if feedback.outcome is RateOutcome.SUCCESS:
            return self._on_success(state, feedback)
        # CLIENT_ERROR: carries no rate information, so it is not treated as
        # any. The success run is left untouched rather than reset, since
        # interrupting it would let a page of broken links delay an increase
        # the site's actual behaviour had already earned.
        return state.rate

    def state_for(self, domain: DomainName) -> DomainRateState | None:
        """Return ``domain``'s adaptive state, or ``None`` if untracked.

        ``None`` means "nothing has been observed about this domain", which
        is a different answer from "this domain is at the default rate" —
        every untracked domain is at the default, and only some of them have
        been considered at all.
        """
        state = self._states.get(domain)
        return None if state is None else state.view()

    def snapshot(self) -> RateSnapshot:
        """Return an immutable view of every tracked domain.

        Safe to poll: it is O(tracked domains) and touches no I/O.
        """
        return RateSnapshot(
            taken_at=self._clock(),
            domains={domain: state.view() for domain, state in self._states.items()},
            minimum_rate=self._minimum,
            maximum_rate=self._maximum,
        )

    def reset(self, domain: DomainName) -> None:
        """Forget everything learned about ``domain``.

        For operational intervention — a site whose limits have been
        renegotiated, or one whose state was learned during an incident that
        has since been fixed. The next observation starts from the configured
        default again.
        """
        self._states.pop(domain, None)

    def _state_for(self, domain: DomainName) -> _DomainState:
        """Return ``domain``'s state, creating it at the starting rate."""
        state = self._states.get(domain)
        if state is None:
            state = _DomainState(domain, self._starting_rate, self._config.burst_capacity)
            self._states[domain] = state
        return state

    def _on_success(self, state: _DomainState, feedback: RateFeedback) -> float:
        """Advance the success run, and increase once it is long enough."""
        state.consecutive_failures = 0
        if self._is_slow(feedback):
            # The run resets rather than advancing: the point of counting is
            # to establish that a rate is *sustainably* comfortable, and a
            # response that arrived slowly is not evidence of comfort.
            state.consecutive_successes = 0
            _logger.debug(
                "slow response; holding rate",
                extra={
                    "domain": state.domain.value,
                    "requests_per_second": state.rate,
                    "latency_seconds": feedback.latency_seconds,
                    "latency_threshold_seconds": self._config.latency_threshold_seconds,
                },
            )
            return state.rate

        state.consecutive_successes += 1
        if state.consecutive_successes < self._successes_before_increase:
            return state.rate
        return self._increase(state)

    def _is_slow(self, feedback: RateFeedback) -> bool:
        """Return whether a successful response took too long to count.

        Unknown latency is not slow. A transport that does not measure
        response time should not have every one of its successes silently
        refused credit — the absence of a measurement is not a bad one.
        """
        return (
            feedback.latency_seconds is not None
            and feedback.latency_seconds > self._config.latency_threshold_seconds
        )

    def _increase(self, state: _DomainState) -> float:
        """Add one step, clamped to the ceiling, and report it."""
        previous = state.rate
        state.rate = _rounded(min(self._maximum, previous + self._increase_step))
        state.consecutive_successes = 0
        if state.rate == previous:
            # Already at the ceiling. The run is still reset, so a domain
            # pinned at the maximum does not accumulate an unbounded count
            # that would produce an instant increase the moment the ceiling
            # were raised.
            return state.rate

        now = self._clock()
        held_for = state.view().seconds_since_adjustment(now)
        state.last_adjusted_at = now
        state.increases += 1
        event = RateIncreased(
            domain=state.domain,
            previous_rate=previous,
            new_rate=state.rate,
            step=state.rate - previous,
            consecutive_successes=self._successes_before_increase,
            at_maximum=state.rate >= self._maximum,
        )
        _logger.info(
            "rate increased",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "domain": state.domain.value,
                "previous_rate": previous,
                "requests_per_second": state.rate,
                "step": event.step,
                "successes_required": self._successes_before_increase,
                "at_maximum": event.at_maximum,
                "held_previous_rate_seconds": _rounded_or_none(held_for),
                "increases": state.increases,
            },
        )
        return state.rate

    def _decrease(self, state: _DomainState, outcome: RateOutcome) -> float:
        """Multiply the rate down, clamped to the floor, and report it.

        Immediate and unconditional: no run of failures is required, because
        the cost of waiting for confirmation is paid by the site rather than
        by the crawler. The success run is cleared, so recovery has to earn
        the full threshold again from scratch.

        A domain already at the floor still reports the event, with
        ``at_minimum`` set and the two rates equal. That combination is the
        one worth paging on: the crawler has retreated as far as it is
        permitted to and the site is still refusing, which no amount of
        further backing off will fix. Suppressing the record because the
        number did not move would hide exactly the case that needs a human.
        """
        previous = state.rate
        state.rate = _rounded(max(self._minimum, previous * self._decrease_multiplier))
        state.consecutive_successes = 0
        state.consecutive_failures += 1

        now = self._clock()
        held_for = state.view().seconds_since_adjustment(now)
        if state.rate != previous:
            state.last_adjusted_at = now
            state.decreases += 1

        event = RateDecreased(
            domain=state.domain,
            previous_rate=previous,
            new_rate=state.rate,
            multiplier=self._decrease_multiplier,
            outcome=outcome,
            consecutive_failures=state.consecutive_failures,
            at_minimum=state.rate <= self._minimum,
        )
        # WARNING rather than INFO: unlike an increase, this says a site is
        # unhappy with how it is being treated, which is worth an operator's
        # attention even though the crawler is handling it correctly.
        _logger.warning(
            "rate decreased",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "domain": state.domain.value,
                "previous_rate": previous,
                "requests_per_second": state.rate,
                "multiplier": self._decrease_multiplier,
                "outcome": outcome.value,
                "consecutive_failures": state.consecutive_failures,
                "at_minimum": event.at_minimum,
                "held_previous_rate_seconds": _rounded_or_none(held_for),
                "decreases": state.decreases,
            },
        )
        return state.rate

    def _apply_retry_after(
        self, state: _DomainState, feedback: RateFeedback, seconds: float
    ) -> float:
        """Record an explicit Retry-After and decrease alongside it.

        Both halves are necessary and neither is sufficient. Honouring only
        the deadline would have the crawler wait precisely as long as asked
        and then resume at the rate that provoked the request — polite once,
        then straight back to the behaviour the site objected to. Decreasing
        only would ignore a site that stated its terms in words rather than
        leaving them to be inferred.

        The deadline itself is *enforced* by the politeness gate, not here.
        This records what was seen so the state describes the domain
        completely; two enforcers of one deadline would be two answers to
        "may this domain be contacted".
        """
        previous = state.rate
        new_rate = self._decrease(state, feedback.outcome)
        until = feedback.observed_at + timedelta(seconds=seconds)
        state.retry_after_until = until

        event = RetryAfterApplied(
            domain=state.domain,
            retry_after_seconds=seconds,
            retry_after_until=until,
            previous_rate=previous,
            new_rate=new_rate,
        )
        _logger.warning(
            "retry-after applied",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "domain": state.domain.value,
                "retry_after_seconds": seconds,
                "retry_after_until": until.isoformat(),
                "previous_rate": previous,
                "requests_per_second": new_rate,
                "outcome": feedback.outcome.value,
            },
        )
        return new_rate

    def __repr__(self) -> str:
        return (
            f"RateController(domains={len(self._states)}, "
            f"range=[{self._minimum}, {self._maximum}], "
            f"step={self._increase_step}, multiplier={self._decrease_multiplier})"
        )


def _rounded(rate: float) -> float:
    """Return ``rate`` rounded to the comparison precision."""
    return round(rate, _RATE_DECIMALS)


def _rounded_or_none(seconds: float | None) -> float | None:
    """Return ``seconds`` rounded for logging, preserving ``None``."""
    return None if seconds is None else round(seconds, 3)
