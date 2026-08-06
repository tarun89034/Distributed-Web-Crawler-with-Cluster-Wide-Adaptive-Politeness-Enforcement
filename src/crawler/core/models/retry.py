"""Retry models: why an attempt failed, and what should follow from it.

Two values, deliberately separate. :class:`FetchFailure` describes *what
happened* — an observation, complete before anyone has decided anything about
it. :class:`RetryDecision` describes *what the crawler will do about it* — a
judgement, produced by the ``RetryPolicy`` port and by nothing else.

Keeping them apart is what lets the decision be tested without a fetcher and
the observation be logged without a policy. It is also what stops the
orchestrator from computing anything: :class:`CrawlerService` builds the
failure, hands it over, and reads the answer. Every number in the answer —
whether, when, and why — was computed behind the port.
"""

from dataclasses import dataclass
from typing import Self

from crawler.core.exceptions import NetworkError, ValidationError
from crawler.core.value_objects import URL, DomainName

#: The failure is one the crawler expects to pass, so the URL will be tried
#: again. The only reason that accompanies ``should_retry``.
REASON_TRANSIENT: str = "transient"

#: The attempt that failed was the last one permitted.
REASON_EXHAUSTED: str = "exhausted"

#: The failure is a property of the resource rather than of the moment — a
#: ``404``, a redirect loop, a body past the size cap. Trying again would
#: produce the same failure and cost another request to say so.
REASON_PERMANENT: str = "permanent"

#: Retrying is switched off on this node.
REASON_DISABLED: str = "disabled"


@dataclass(frozen=True, slots=True, kw_only=True)
class FetchFailure:
    """One fetch attempt that did not yield a usable page.

    Covers both shapes the failure takes, which is why ``status_code`` and
    ``error`` are each optional and exactly one is normally set. A request
    that never completed has an exception and no status; a request that
    completed with a status the crawler treats as transient has a status and
    no exception. A policy needs to tell them apart because the evidence
    differs: a status is the server *stating* its condition, and an exception
    is this crawler *inferring* one.

    Attributes:
        url: The URL that was attempted.
        domain: Its domain, carried rather than re-derived because the
            backoff is registered against the domain and the caller already
            holds it.
        attempt_number: Which attempt this was, 1-based. The number that just
            failed, not the next one.
        status_code: The response status, when one arrived.
        error: The exception, when the request produced no response at all.
        elapsed_seconds: How long the attempt took before failing.

    Raises:
        ValidationError: If ``attempt_number`` is below 1, or if neither a
            status nor an error is present — a failure that is neither a
            response nor an exception is not a failure anyone can describe.
    """

    url: URL
    domain: DomainName
    attempt_number: int
    status_code: int | None = None
    error: NetworkError | None = None
    elapsed_seconds: float = 0.0

    def __post_init__(self) -> None:
        if self.attempt_number < 1:
            raise ValidationError(f"attempt_number must be >= 1, got {self.attempt_number}")
        if self.status_code is None and self.error is None:
            raise ValidationError(
                f"a fetch failure for {self.url.value} must carry a status code or an error"
            )

    @classmethod
    def from_error(
        cls,
        url: URL,
        domain: DomainName,
        *,
        attempt_number: int,
        error: NetworkError,
        elapsed_seconds: float = 0.0,
    ) -> Self:
        """Return the failure of an attempt that produced no response."""
        return cls(
            url=url,
            domain=domain,
            attempt_number=attempt_number,
            error=error,
            elapsed_seconds=elapsed_seconds,
        )

    @classmethod
    def from_status(
        cls,
        url: URL,
        domain: DomainName,
        *,
        attempt_number: int,
        status_code: int,
        elapsed_seconds: float = 0.0,
    ) -> Self:
        """Return the failure of an attempt the server answered unusably."""
        return cls(
            url=url,
            domain=domain,
            attempt_number=attempt_number,
            status_code=status_code,
            elapsed_seconds=elapsed_seconds,
        )

    @property
    def had_response(self) -> bool:
        """Whether the server answered at all."""
        return self.status_code is not None

    @property
    def description(self) -> str:
        """A short, stable rendering, for an event field or a log line.

        ``http-503`` or ``FetchTimeoutError``: enough to group failures by
        kind without carrying a message whose wording may change.
        """
        if self.status_code is not None:
            return f"http-{self.status_code}"
        return type(self.error).__name__ if self.error is not None else "unknown"


@dataclass(frozen=True, slots=True, kw_only=True)
class RetryDecision:
    """What the crawler will do about one failed attempt.

    Immutable, and complete: a caller reading this needs nothing else to act.
    It carries the delay rather than a deadline because the caller holds the
    clock this crawler runs on and the policy deliberately does not — a policy
    that read the time would be a policy a test could not drive.

    Attributes:
        should_retry: Whether the URL will be attempted again.
        attempt_number: The attempt that failed, 1-based.
        delay_seconds: How long the domain should be left alone before the
            next attempt. ``0.0`` whenever ``should_retry`` is ``False``.
        reason: Why, as one of the module's ``REASON_*`` constants.

    Raises:
        ValidationError: If ``attempt_number`` is below 1, if ``delay_seconds``
            is negative, or if a decision not to retry carries a delay —
            which would be a wait nothing was waiting for.
    """

    should_retry: bool
    attempt_number: int
    delay_seconds: float = 0.0
    reason: str

    def __post_init__(self) -> None:
        if self.attempt_number < 1:
            raise ValidationError(f"attempt_number must be >= 1, got {self.attempt_number}")
        if self.delay_seconds < 0:
            raise ValidationError(f"delay_seconds must be >= 0, got {self.delay_seconds}")
        if not self.should_retry and self.delay_seconds:
            raise ValidationError("a decision not to retry must not carry a delay")

    @classmethod
    def retry(cls, *, attempt_number: int, delay_seconds: float) -> Self:
        """Return the decision to attempt again after ``delay_seconds``."""
        return cls(
            should_retry=True,
            attempt_number=attempt_number,
            delay_seconds=delay_seconds,
            reason=REASON_TRANSIENT,
        )

    @classmethod
    def give_up(cls, *, attempt_number: int, reason: str) -> Self:
        """Return the decision not to attempt again, for ``reason``."""
        return cls(should_retry=False, attempt_number=attempt_number, reason=reason)

    @property
    def next_attempt_number(self) -> int:
        """The attempt this decision schedules, or the one that failed.

        Reading it on a decision not to retry gives the failed attempt back
        unchanged, so a caller reporting "this URL was given up after N
        attempts" and one reporting "attempt N+1 is scheduled" can both read
        the same value without guarding first.
        """
        return self.attempt_number + 1 if self.should_retry else self.attempt_number
