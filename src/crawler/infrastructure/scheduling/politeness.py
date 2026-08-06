"""Per-domain politeness: token buckets, Retry-After, and domain fairness.

Implements the :class:`~crawler.core.interfaces.DispatchGate` port. See
``docs/Architecture.md`` for why gating sits between scheduling and dispatch.
"""

from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final, final

from crawler.core.clock import Clock
from crawler.core.config import RateLimiterConfig
from crawler.core.events import DispatchAllowed, RetryAfterRegistered, TokenConsumed
from crawler.core.exceptions import RateLimiterError
from crawler.core.interfaces import RatePolicy
from crawler.core.logging import get_logger
from crawler.core.models import (
    READY,
    DispatchCandidate,
    DispatchDecision,
    DomainPolitenessView,
    PolitenessSnapshot,
    RateFeedback,
)
from crawler.core.value_objects import DomainName
from crawler.infrastructure.scheduling.rate_policy import ConstantRatePolicy
from crawler.infrastructure.scheduling.token_bucket import TokenBucket

_logger = get_logger(__name__)

#: A domain has no tokens left; it becomes eligible again as they refill.
REASON_RATE_LIMITED: Final = "rate-limited"

#: The domain asked to be left alone until a deadline.
REASON_RETRY_AFTER: Final = "retry-after"

#: The host's ``robots.txt`` asks for a longer interval than has elapsed
#: since this domain last released a URL.
REASON_CRAWL_DELAY: Final = "crawl-delay"

#: A fetch against this domain failed and is being backed off before the
#: crawler tries again. The crawler's own decision, unlike the three above.
REASON_RETRY_BACKOFF: Final = "retry-backoff"

#: Sentinel rank for a domain that has never dispatched, so it sorts ahead
#: of every domain that has.
_NEVER_DISPATCHED: Final = -1


@dataclass(slots=True)
class DomainPolitenessState:
    """Live politeness state for one domain.

    Mutable by design: a token bucket is a running balance, not a value.
    Callers outside the controller should read
    :meth:`PolitenessController.current_state`, which returns an immutable
    view instead.

    Attributes:
        domain: The domain this state governs.
        bucket: Its token bucket.
        requests_per_second: The rate currently configured for it.
        last_dispatch_at: When it last released a URL, or ``None``.
        last_dispatch_sequence: Monotonic rank of its last dispatch, used for
            round-robin. Deliberately separate from ``last_dispatch_at``:
            two dispatches can share a timestamp — trivially so under a
            frozen test clock — and rotation must still be a total order.
        retry_after_until: Deadline before which dispatch is refused
            outright, or ``None``.
        retry_backoff_until: Deadline the crawler set itself after a failed
            fetch, or ``None``. Held apart from ``retry_after_until`` even
            though both are deadlines: one is the site's instruction and one
            is this crawler's decision, and folding them together would let a
            backoff overwrite a ``Retry-After`` the site is entitled to have
            honoured.
        crawl_delay_seconds: Interval the host's ``robots.txt`` asks for
            between requests, or ``None``. Measured from
            ``last_dispatch_at``, so a domain that has never dispatched is
            never held by it — a first request cannot be too soon after a
            previous one that does not exist.
        dispatch_count: How many dispatches this domain has been granted.
    """

    domain: DomainName
    bucket: TokenBucket
    requests_per_second: float
    last_dispatch_at: datetime | None = None
    last_dispatch_sequence: int = _NEVER_DISPATCHED
    retry_after_until: datetime | None = None
    retry_backoff_until: datetime | None = None
    crawl_delay_seconds: float | None = None
    dispatch_count: int = 0


@final
class PolitenessController:
    """Decides whether a domain may be contacted, and records that it was.

    Four independent brakes, checked in that order:

    1. **Retry-After.** An explicit deadline from the site. While it holds,
       dispatch is refused no matter how many tokens are available — the
       site asked to be left alone, and a full bucket is not permission to
       ignore that.
    2. **Retry backoff.** A deadline this crawler set itself after a fetch
       against the domain failed. The one brake here that is the crawler's
       own decision rather than the site's instruction or the operator's
       configuration, which is why it is held separately from the deadline
       above rather than reusing it.
    3. **Crawl-delay.** The interval the host's ``robots.txt`` asks for
       between requests, measured from this domain's last dispatch.
    4. **Token bucket.** The configured steady-state rate with a burst
       allowance.

    **A domain waits for the longest of the four, never the shortest.** They
    are not alternatives to choose between: each expresses a separate promise,
    and satisfying one says nothing about the others. A host asking for thirty
    seconds between requests has not thereby consented to the burst its token
    bucket would otherwise permit, and a full bucket is not an argument against
    a deadline the host set itself. Taking the maximum is what makes adding a
    brake always slow the crawler down and never speed it up — and it is why a
    fourth one could be added here without revisiting the other three.

    That is also why the ``Crawl-delay`` is enforced here rather than by the
    rate policy. A policy answers *how fast may this domain be crawled* and may
    revise its answer as evidence arrives; a published delay is not evidence
    and is not open to revision, so it belongs beside ``Retry-After`` — with
    the instructions — rather than among the inferences. An adaptive policy
    that had learned a faster rate cannot override it.

    Domains are tracked lazily: state is created the first time a domain is
    seen, starting with a full bucket so a newly discovered site can be
    contacted at once.

    Nothing here sleeps or owns a timer. :meth:`next_wakeup` computes when
    the next domain becomes eligible and leaves waiting to the caller.
    """

    __slots__ = ("_capacity", "_clock", "_dispatch_counter", "_rate_policy", "_states")

    def __init__(
        self,
        config: RateLimiterConfig,
        *,
        clock: Clock,
        rate_policy: RatePolicy | None = None,
    ) -> None:
        """Initialise the controller.

        Args:
            config: Burst capacity, and the default rate when no policy is
                supplied.
            clock: Source of the current time; never read from the system
                clock directly.
            rate_policy: Decides how fast each domain may be crawled.
                Defaults to a :class:`ConstantRatePolicy` over ``config``,
                which is what the controller did before rates were a
                separate concern.

        Note that capacity is *not* a policy concern. The policy answers
        "how fast", which the bucket's refill rate expresses; burst capacity
        is a property of the enforcement mechanism and stays in config.
        """
        self._capacity = float(config.burst_capacity)
        self._clock = clock
        self._rate_policy: RatePolicy = (
            rate_policy if rate_policy is not None else ConstantRatePolicy.from_config(config)
        )
        self._states: dict[DomainName, DomainPolitenessState] = {}
        self._dispatch_counter = 0

    @property
    def rate_policy(self) -> RatePolicy:
        """The policy deciding each domain's rate."""
        return self._rate_policy

    @property
    def tracked_domains(self) -> int:
        """Number of domains with politeness state."""
        return len(self._states)

    def can_dispatch(self, domain: DomainName) -> bool:
        """Return whether ``domain`` may be contacted right now.

        Pure inspection — no tokens are spent, so asking is free and
        repeatable.
        """
        return self._blocking_reason(domain) is None

    def evaluate(self, candidate: DispatchCandidate) -> DispatchDecision:
        """Return whether ``candidate`` may be dispatched now."""
        reason = self._blocking_reason(candidate.domain)
        if reason is None:
            return DispatchDecision.allow(candidate)
        return DispatchDecision.deny(candidate, reason)

    def select(self, candidates: Sequence[DispatchCandidate]) -> DispatchDecision:
        """Choose which candidate to dispatch, favouring domain fairness.

        ``candidates`` arrives in the frontier's dispatch order. Among those
        whose domains are eligible, the one whose domain dispatched least
        recently wins, ties broken by that order. That is a deterministic
        round-robin: every dispatch sends its domain to the back of the
        rotation, so a domain with a deep backlog cannot monopolise the node
        while other eligible domains wait.

        Reordering is confined to this window, so priority and ageing still
        govern *which* work is under consideration; fairness only decides
        between the contenders.

        Raises:
            ValueError: If ``candidates`` is empty — there would be nothing
                to report a decision about.
        """
        if not candidates:
            raise ValueError("select requires at least one candidate")

        best: DispatchCandidate | None = None
        best_rank: tuple[int, int] | None = None
        for position, candidate in enumerate(candidates):
            if self._blocking_reason(candidate.domain) is not None:
                continue
            state = self._states.get(candidate.domain)
            rank = (
                state.last_dispatch_sequence if state is not None else _NEVER_DISPATCHED,
                position,
            )
            if best_rank is None or rank < best_rank:
                best_rank = rank
                best = candidate

        if best is None:
            head = candidates[0]
            reason = self._blocking_reason(head.domain) or REASON_RATE_LIMITED
            return DispatchDecision.deny(head, reason)
        return DispatchDecision.allow(best, READY)

    def reserve(self, candidate: DispatchCandidate) -> None:
        """Charge ``candidate``'s dispatch against its domain's allowance.

        Raises:
            RateLimiterError: If the domain had no token to spend. Reaching
                here means the candidate was dispatched without an allowing
                decision, which is a scheduling bug rather than a rate
                condition, so it is loud rather than silently tolerated.
        """
        remaining = self.reserve_token(candidate.domain)
        event = DispatchAllowed(
            domain=candidate.domain,
            url=candidate.entry.url,
            remaining_tokens=remaining,
        )
        # Adapter-level detail at DEBUG: the scheduler logs the dispatch
        # itself at INFO, and duplicating it here would double every
        # dispatched URL in the log stream.
        _logger.debug(
            "dispatch allowed",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "domain": candidate.domain.value,
                "url": candidate.entry.url.value,
                "remaining_tokens": round(remaining, 4),
            },
        )

    def reserve_token(self, domain: DomainName) -> float:
        """Spend one token for ``domain`` and record the dispatch.

        Returns:
            Tokens remaining after the charge.

        Raises:
            RateLimiterError: If no token was available.
        """
        state = self._state_for(domain)
        if not state.bucket.consume():
            raise RateLimiterError(
                f"no token available for {domain.value}; "
                "reserve_token was called without an allowing decision"
            )
        self._dispatch_counter += 1
        state.last_dispatch_at = self._clock()
        state.last_dispatch_sequence = self._dispatch_counter
        state.dispatch_count += 1

        remaining = state.bucket.peek()
        event = TokenConsumed(domain=domain, tokens_consumed=1.0, remaining_tokens=remaining)
        _logger.debug(
            "token consumed",
            extra={
                "event": type(event).__name__,
                "domain": domain.value,
                "remaining_tokens": round(remaining, 4),
                "dispatch_count": state.dispatch_count,
            },
        )
        return remaining

    def register_retry_after(self, domain: DomainName, until: datetime) -> None:
        """Refuse dispatch for ``domain`` until ``until``.

        A deadline already in the past is recorded as no deadline rather
        than rejected, so a stale header cannot wedge a domain.

        Raises:
            RateLimiterError: If ``until`` is not timezone-aware, since
                comparing it to the clock would otherwise be ambiguous.
        """
        if until.tzinfo is None:
            raise RateLimiterError(
                f"retry-after deadline for {domain.value} must be timezone-aware"
            )
        state = self._state_for(domain)
        now = self._clock()
        state.retry_after_until = until if until > now else None

        event = RetryAfterRegistered(domain=domain, retry_after_until=until)
        _logger.info(
            "retry-after registered",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "domain": domain.value,
                "retry_after_until": until.isoformat(),
                "active": state.retry_after_until is not None,
            },
        )

    def register_retry_after_seconds(self, domain: DomainName, seconds: float) -> None:
        """Refuse dispatch for ``domain`` for ``seconds`` from now.

        Convenience for the delta form of the ``Retry-After`` header.

        Raises:
            RateLimiterError: If ``seconds`` is negative.
        """
        if seconds < 0:
            raise RateLimiterError(f"retry-after seconds must be >= 0, got {seconds}")
        self.register_retry_after(domain, self._clock() + timedelta(seconds=seconds))

    def clear_retry_after(self, domain: DomainName) -> None:
        """Drop any Retry-After deadline held against ``domain``."""
        state = self._states.get(domain)
        if state is not None:
            state.retry_after_until = None

    def register_retry_backoff(self, domain: DomainName, seconds: float) -> None:
        """Leave ``domain`` alone for at least ``seconds`` from now.

        Satisfies the :class:`~crawler.core.interfaces.RetryBackoffSink` port
        structurally, so the crawl orchestrator can report a backoff without
        naming this class.

        **Extends rather than replaces.** A deadline further out than the one
        being registered is kept, because a domain failing repeatedly is
        asking to be left alone for longer each time and a later registration
        that moved the deadline earlier would let a flurry of failures shorten
        the wait. Deliberately the same direction as
        :meth:`_ready_at`'s longest-of rule, one level down.

        A backoff of zero is recorded as no backoff rather than as a deadline
        that has already passed, which keeps the fast path in
        :meth:`_blocking_reason` reading no clock for the overwhelming
        majority of domains that have never failed.

        Raises:
            RateLimiterError: If ``seconds`` is negative — a backoff into the
                past is not a wait anyone could serve.
        """
        if seconds < 0:
            raise RateLimiterError(f"retry backoff seconds must be >= 0, got {seconds}")
        state = self._state_for(domain)
        if seconds == 0:
            return
        until = self._clock() + timedelta(seconds=seconds)
        if state.retry_backoff_until is None or until > state.retry_backoff_until:
            state.retry_backoff_until = until

    def clear_retry_backoff(self, domain: DomainName) -> None:
        """Drop any retry backoff held against ``domain``.

        For an operator intervening, and for the tests. Nothing on the crawl
        path calls this: a backoff expires on its own, and clearing one
        because a *different* URL on the domain succeeded would discard
        evidence about the host gathered from the URL that failed.
        """
        state = self._states.get(domain)
        if state is not None:
            state.retry_backoff_until = None

    def retry_backoff_for(self, domain: DomainName) -> datetime | None:
        """Return ``domain``'s active retry backoff deadline, if any."""
        state = self._states.get(domain)
        if state is None or state.retry_backoff_until is None:
            return None
        return state.retry_backoff_until if self._clock() < state.retry_backoff_until else None

    def register_crawl_delay(self, domain: DomainName, seconds: float | None) -> None:
        """Require at least ``seconds`` between dispatches for ``domain``.

        Satisfies the :class:`~crawler.core.interfaces.CrawlDelaySink` port
        structurally, so whatever holds a robots verdict can report the figure
        without naming this class.

        ``None`` or a non-positive value clears any delay held. Clearing
        matters as much as setting: a host that has removed its ``Crawl-delay``
        has asked to be crawled at the ordinary rate again, and a delay that
        outlived the line that created it would be this crawler inventing a
        restriction nobody published.

        Idempotent by construction, which is what makes it safe to call on
        every dispatch: the caller holds a verdict rather than a change
        notification, and comparing the two to decide whether to report would
        put the tracking of what politeness already knows in the wrong place.
        """
        state = self._state_for(domain)
        state.crawl_delay_seconds = seconds if seconds is not None and seconds > 0 else None

    def crawl_delay_for(self, domain: DomainName) -> float | None:
        """Return the interval ``domain`` is held to between requests, if any."""
        state = self._states.get(domain)
        return None if state is None else state.crawl_delay_seconds

    def set_rate(self, domain: DomainName, requests_per_second: float) -> None:
        """Retune ``domain``'s steady-state rate directly, keeping its balance.

        A manual override that bypasses the rate policy — useful for
        operational intervention. A policy-driven change goes through
        :meth:`record_feedback` instead, so the policy remains the authority
        on what the rate *should* be.

        Raises:
            RateLimiterError: If the rate is not positive.
        """
        state = self._state_for(domain)
        state.bucket.set_refill_rate(requests_per_second)
        state.requests_per_second = requests_per_second

    def record_feedback(self, domain: DomainName, feedback: RateFeedback) -> None:
        """Report an observation about ``domain`` to the rate policy.

        The policy decides whether the rate changes; the controller then
        re-syncs the bucket if it did. With the constant policy nothing ever
        changes, so this is a no-op — the seam exists so an adaptive policy
        needs no controller changes.

        Retuning credits elapsed time at the *old* rate before switching, so
        a rate change never retroactively reprices time already served and
        the existing balance survives.
        """
        self._rate_policy.update_rate(domain, feedback)
        state = self._state_for(domain)
        updated = self._rate_policy.current_rate(domain)
        if updated != state.requests_per_second:
            state.bucket.set_refill_rate(updated)
            state.requests_per_second = updated
            _logger.info(
                "domain rate changed",
                extra={
                    "domain": domain.value,
                    "requests_per_second": updated,
                    "outcome": feedback.outcome.value,
                },
            )

    def current_state(self, domain: DomainName) -> DomainPolitenessView:
        """Return an immutable view of ``domain``'s politeness state.

        Creates state for an unseen domain, so the answer always describes
        what dispatch would actually do.
        """
        return self._view_for(self._state_for(domain))

    def next_wakeup(self, domains: Iterable[DomainName] | None = None) -> datetime | None:
        """Return when the next blocked domain becomes eligible.

        Args:
            domains: Restrict the answer to these domains — normally the ones
                with queued work, since a blocked domain with an empty queue
                is not a reason to wake. Defaults to every tracked domain.

        Returns:
            The earliest instant at which some considered domain becomes
            dispatchable, or ``None`` if none is blocked.

        This computes a deadline and nothing else: no sleeping, no timer, no
        callback. The caller decides what to do with it.
        """
        considered = (
            self._states.values()
            if domains is None
            else [self._states[d] for d in domains if d in self._states]
        )
        now = self._clock()
        earliest: datetime | None = None
        for state in considered:
            ready_at = self._ready_at(state, now)
            if ready_at is None:
                continue
            earliest = ready_at if earliest is None else min(earliest, ready_at)
        return earliest

    def snapshot(self) -> PolitenessSnapshot:
        """Return an immutable view of every tracked domain."""
        now = self._clock()
        views = tuple(
            self._view_for(state)
            for state in sorted(self._states.values(), key=lambda s: s.domain.value)
        )
        return PolitenessSnapshot(taken_at=now, domains=views, next_wakeup=self.next_wakeup())

    def _state_for(self, domain: DomainName) -> DomainPolitenessState:
        state = self._states.get(domain)
        if state is None:
            rate = self._rate_policy.current_rate(domain)
            state = DomainPolitenessState(
                domain=domain,
                bucket=TokenBucket(
                    capacity=self._capacity,
                    refill_rate=rate,
                    clock=self._clock,
                ),
                requests_per_second=rate,
            )
            self._states[domain] = state
        return state

    def _blocking_reason(self, domain: DomainName) -> str | None:
        """Return why ``domain`` is held back, or ``None`` if it may proceed."""
        state = self._state_for(domain)
        # The clock is only read when a deadline exists: this runs once per
        # candidate in every dispatch window, and the overwhelming majority
        # of domains have no Retry-After outstanding.
        if state.retry_after_until is not None:
            if self._clock() < state.retry_after_until:
                return REASON_RETRY_AFTER
            # Expired: clear it lazily so the check stays cheap.
            state.retry_after_until = None
        if state.retry_backoff_until is not None:
            if self._clock() < state.retry_backoff_until:
                return REASON_RETRY_BACKOFF
            state.retry_backoff_until = None
        if self._crawl_delay_until(state) is not None:
            return REASON_CRAWL_DELAY
        if state.bucket.peek() < 1.0:
            return REASON_RATE_LIMITED
        return None

    def _crawl_delay_until(self, state: DomainPolitenessState) -> datetime | None:
        """Return when ``state``'s crawl delay elapses, or ``None`` if it has.

        ``None`` also covers a domain with no delay and one that has never
        dispatched — in both cases there is nothing to have waited since, and
        the clock is not read at all.
        """
        delay = state.crawl_delay_seconds
        if delay is None or state.last_dispatch_at is None:
            return None
        ready_at = state.last_dispatch_at + timedelta(seconds=delay)
        return ready_at if self._clock() < ready_at else None

    def _ready_at(self, state: DomainPolitenessState, now: datetime) -> datetime | None:
        """Return when ``state`` becomes dispatchable, or ``None`` if it is.

        The **latest** of the outstanding constraints, not the earliest. Waking
        at the first one to clear would produce a worker that woke, found the
        domain still held by another, and slept again — busy-waiting dressed up
        as a schedule.

        Written as running comparisons rather than a list and a ``max``: this
        runs once per tracked domain inside :meth:`next_wakeup`, which every
        idle crawl worker calls, and a list allocated per domain per wakeup is
        garbage created on the one path that exists to avoid doing work.
        """
        latest: datetime | None = None

        deadline = state.retry_after_until
        if deadline is not None and now < deadline:
            latest = deadline

        backoff = state.retry_backoff_until
        if backoff is not None and now < backoff and (latest is None or backoff > latest):
            latest = backoff

        delayed = self._crawl_delay_until(state)
        if delayed is not None and (latest is None or delayed > latest):
            latest = delayed

        wait = state.bucket.time_until_next_token()
        if wait > 0:
            refilled = now + timedelta(seconds=wait)
            if latest is None or refilled > latest:
                latest = refilled
        return latest

    def _view_for(self, state: DomainPolitenessState) -> DomainPolitenessView:
        now = self._clock()
        active_deadline = (
            state.retry_after_until
            if state.retry_after_until is not None and now < state.retry_after_until
            else None
        )
        active_backoff = (
            state.retry_backoff_until
            if state.retry_backoff_until is not None and now < state.retry_backoff_until
            else None
        )
        tokens = state.bucket.peek()
        delayed = self._crawl_delay_until(state) is not None
        return DomainPolitenessView(
            domain=state.domain,
            available_tokens=tokens,
            capacity=state.bucket.capacity,
            requests_per_second=state.requests_per_second,
            retry_after_until=active_deadline,
            retry_backoff_until=active_backoff,
            crawl_delay_seconds=state.crawl_delay_seconds,
            blocked=(
                active_deadline is not None or active_backoff is not None or delayed or tokens < 1.0
            ),
            last_dispatch_at=state.last_dispatch_at,
            queued_dispatches=state.dispatch_count,
        )

    def retry_after_for(self, domain: DomainName) -> datetime | None:
        """Return ``domain``'s active Retry-After deadline, if any.

        Lets the scheduler annotate a blocked dispatch with the deadline
        without reaching into controller internals.
        """
        state = self._states.get(domain)
        if state is None or state.retry_after_until is None:
            return None
        return state.retry_after_until if self._clock() < state.retry_after_until else None

    def __repr__(self) -> str:
        delayed = sum(1 for state in self._states.values() if state.crawl_delay_seconds is not None)
        backed_off = sum(
            1 for state in self._states.values() if state.retry_backoff_until is not None
        )
        return (
            f"PolitenessController(domains={len(self._states)}, "
            f"crawl_delayed={delayed}, backed_off={backed_off}, "
            f"policy={self._rate_policy!r}, capacity={self._capacity})"
        )
