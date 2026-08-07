"""Exponential backoff with jitter, behind the ``RetryPolicy`` port.

The whole retry algorithm, and the only place in the codebase that multiplies
a delay by anything. See ``docs/Architecture.md`` for why the decision lives
behind a port and the *waiting* lives in the politeness controller.

Pure by construction: no clock, no state between calls, no per-URL table.
Everything a decision needs arrives on the :class:`FetchFailure`, and the
attempt count on it travelled there from the queue entry — which is what makes
the count survive a restart without anything here remembering it.
"""

from collections.abc import Sequence
from random import Random
from typing import Final, final

from crawler.core.config import RetryConfig
from crawler.core.exceptions import (
    BlockedAddressError,
    NetworkError,
    ResponseTooLargeError,
    TooManyRedirectsError,
)
from crawler.core.models import (
    REASON_DISABLED,
    REASON_EXHAUSTED,
    REASON_PERMANENT,
    FetchFailure,
    RetryDecision,
)

#: Network failures that will recur identically however often they are
#: retried, so retrying costs a request and learns nothing.
#:
#: A redirect loop is the site's configuration, not its weather: the server
#: answered every time and will answer the same way again. A body past the
#: size cap will be past it next time too. Everything else the fetcher
#: raises — a timeout, a reset connection, a name that would not resolve — is
#: a statement about this moment, which is exactly what a retry is for.
_PERMANENT_ERRORS: Final[tuple[type[NetworkError], ...]] = (
    TooManyRedirectsError,
    ResponseTooLargeError,
    # A refused address is a refusal by this crawler, not a failure by the
    # host. Retrying it would spend the whole budget arriving at the same
    # answer, and the answer will not change until an operator changes the
    # configuration.
    BlockedAddressError,
)

#: Fraction of the computed backoff that is never jittered away. Jitter
#: spreads the remainder, so a jittered delay lands in ``[d/2, d]`` and can
#: never collapse to an immediate retry against a host that has just failed.
_JITTER_FLOOR: Final = 0.5


@final
class ExponentialBackoffRetryPolicy:
    """Decides retries by attempt count, failure kind, and a growing delay.

    Implements the :class:`~crawler.core.interfaces.RetryPolicy` port.

    The delay for the attempt after attempt *n* is
    ``base * multiplier ** (n - 1)``, capped at ``max_delay`` and then
    optionally jittered into the upper half of that value. Growth is what
    separates a retry from a retry loop: a host that is briefly unreachable is
    re-tried almost at once, and one that is down stops being asked several
    times a minute within three attempts.

    Jitter is drawn from an **injected** :class:`random.Random`, so a test
    seeds it and gets the same sequence every run. That is the same treatment
    the clock gets everywhere else in this codebase and for the same reason:
    a component that reaches for a global source of variation is one whose
    behaviour cannot be pinned.
    """

    __slots__ = ("_config", "_random")

    def __init__(self, config: RetryConfig, *, random: Random | None = None) -> None:
        """Initialise the policy.

        Args:
            config: Attempt budget, backoff shape, and the retryable statuses.
            random: Source of jitter. Defaults to a fresh, unseeded
                :class:`random.Random` — deliberately its own instance rather
                than the ``random`` module's shared one, so seeding anything
                else in the process cannot change this crawler's backoff and
                this crawler's backoff cannot consume anyone else's sequence.
        """
        self._config = config
        self._random = random if random is not None else Random()

    @property
    def max_attempts(self) -> int:
        """Total attempts permitted per URL, the first included."""
        return self._config.max_attempts

    @property
    def enabled(self) -> bool:
        """Whether this policy ever schedules a retry."""
        return self._config.enabled

    @property
    def retry_status_codes(self) -> Sequence[int]:
        """Response statuses treated as transient."""
        return self._config.retry_status_codes

    def decide(self, failure: FetchFailure) -> RetryDecision:
        """Return what should happen after ``failure``.

        The checks are ordered cheapest-and-most-decisive first. Whether
        retrying is switched on at all does not depend on the failure;
        whether the budget is spent does not depend on the failure's kind;
        only then is the kind itself examined. A ``404`` on a node with
        retries disabled is reported as disabled rather than as permanent,
        which is the more useful of the two true answers: it names the thing
        an operator could change.
        """
        attempt = failure.attempt_number
        if not self._config.enabled:
            return RetryDecision.give_up(attempt_number=attempt, reason=REASON_DISABLED)
        if attempt >= self._config.max_attempts:
            return RetryDecision.give_up(attempt_number=attempt, reason=REASON_EXHAUSTED)
        if not self._is_transient(failure):
            return RetryDecision.give_up(attempt_number=attempt, reason=REASON_PERMANENT)
        return RetryDecision.retry(
            attempt_number=attempt,
            delay_seconds=self._delay_after(attempt),
        )

    def is_transient_status(self, status_code: int) -> bool:
        """Whether a response carrying ``status_code`` is worth repeating.

        ``False`` for everything while retrying is switched off, which is what
        makes a node with ``CRAWLER_RETRY_ENABLED=false`` hand every response
        to the parser exactly as it did before this milestone — including the
        ``503`` that a retrying node would short-circuit.
        """
        return self._config.enabled and self._config.retries(status_code)

    def _is_transient(self, failure: FetchFailure) -> bool:
        """Whether ``failure`` is the kind that another attempt might survive.

        A response and an exception are judged by different evidence, which is
        why they are not folded together. A status is the server stating its
        own condition and the configured set is the operator's reading of
        which statements mean *not now*. An exception is this crawler
        inferring a condition it was never told, and the only ones excluded
        are those whose cause is visibly the resource rather than the moment.
        """
        if failure.status_code is not None:
            return self._config.retries(failure.status_code)
        if failure.error is None:  # pragma: no cover - the model forbids it
            return False
        return not isinstance(failure.error, _PERMANENT_ERRORS)

    def _delay_after(self, attempt: int) -> float:
        """Return the backoff before the attempt following ``attempt``."""
        growth = self._config.multiplier ** (attempt - 1)
        delay = min(self._config.base_delay_seconds * growth, self._config.max_delay_seconds)
        if not self._config.jitter:
            return delay
        floor = delay * _JITTER_FLOOR
        return floor + self._random.random() * (delay - floor)

    def __repr__(self) -> str:
        return (
            f"ExponentialBackoffRetryPolicy(enabled={self._config.enabled}, "
            f"max_attempts={self._config.max_attempts}, "
            f"base={self._config.base_delay_seconds}s, "
            f"multiplier={self._config.multiplier}, "
            f"max={self._config.max_delay_seconds}s, "
            f"jitter={self._config.jitter})"
        )
