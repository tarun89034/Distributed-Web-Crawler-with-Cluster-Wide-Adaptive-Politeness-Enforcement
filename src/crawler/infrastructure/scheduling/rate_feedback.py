"""The :class:`RateFeedbackProcessor` — responses become rate observations.

The translation layer between what a fetch produced and what a rate policy
understands. It reads what the fetcher already returns and turns it into
:class:`~crawler.core.models.RateFeedback`; the fetcher itself is untouched
and knows nothing about rates, which is deliberate. Fetching is about
retrieving bytes, and a fetcher that also classified its own results for a
congestion controller would be two components with one name.
"""

from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Final, final

from crawler.core.clock import Clock, system_clock
from crawler.core.domain import RateOutcome
from crawler.core.exceptions import (
    BlockedAddressError,
    FetchTimeoutError,
    NetworkError,
    ResponseTooLargeError,
    TooManyRedirectsError,
)
from crawler.core.interfaces import RateFeedbackSink
from crawler.core.logging import get_logger
from crawler.core.models import FetchResult, RateFeedback
from crawler.core.value_objects import DomainName

_logger = get_logger(__name__)

#: The one status that means "you specifically are going too fast". Every
#: other congestion signal is inferred; this one is stated.
_TOO_MANY_REQUESTS: Final = 429

#: Header carrying an explicit "leave me alone until" instruction.
_RETRY_AFTER: Final = "retry-after"

#: Longest delay a ``Retry-After`` is honoured for. A header asking for a
#: week is far more likely to be a misconfiguration than a considered
#: request, and honouring it literally would silently drop a site from the
#: crawl for longer than anyone would think to look.
_MAX_RETRY_AFTER_SECONDS: Final = 24 * 60 * 60.0


@final
class RateFeedbackProcessor:
    """Classifies fetch outcomes and delivers them to the rate policy.

    One call per completed request, and it does two things: decide what the
    response says about the site's tolerance, and hand that — plus any
    explicit deadline — to the sink. Both are needed. Reporting the
    classification without the deadline would have the crawler decrease its
    rate and then immediately ignore a site that asked in words to be left
    alone; registering the deadline without the classification would have it
    wait exactly as long as asked and then resume at the rate that provoked
    the request.

    **Classification is not re-derivable downstream, and is not meant to
    be.** The controller acts on :class:`RateOutcome` and never looks at a
    status code. That leaves exactly one place where "what does this response
    mean" is decided, which is what stops a second, subtly different
    classifier appearing the first time some other component wants to know
    whether a site is struggling.

    The mapping:

    ==========================  ===================  ========================
    Observed                    Outcome              Why
    ==========================  ===================  ========================
    ``2xx``, ``3xx``, ``1xx``   ``SUCCESS``          The site served the
                                                     request and coped.
    ``429``                     ``THROTTLED``        Stated, not inferred:
                                                     the strongest signal.
    ``5xx``                     ``SERVER_ERROR``     The site failed under
                                                     the load it is being
                                                     given.
    Other ``4xx``               ``CLIENT_ERROR``     The site answered fine;
                                                     the request was wrong.
    Timeout                     ``TIMEOUT``          No answer in time —
                                                     indistinguishable from
                                                     overload from here.
    Connection refused, DNS     ``SERVER_ERROR``     The site failed to
                                                     serve. Whether that is
                                                     load or an outage
                                                     cannot be told apart,
                                                     and both want less
                                                     traffic.
    Body over the cap           ``CLIENT_ERROR``     The crawler's own
                                                     limit. Nothing to do
                                                     with the site's load.
    Redirect limit exceeded     ``CLIENT_ERROR``     A property of the
                                                     site's structure, not
                                                     of its capacity.
    ==========================  ===================  ========================

    The last two rows are the ones an obvious implementation gets wrong.
    Both are *failures* — no usable response came back — but neither is
    evidence the site is struggling, and treating "we refused to download a
    500 MB file" as congestion would have the crawler throttle itself for a
    limit it chose.
    """

    __slots__ = ("_clock", "_max_retry_after_seconds", "_sink")

    def __init__(
        self,
        sink: RateFeedbackSink,
        *,
        clock: Clock | None = None,
        max_retry_after_seconds: float = _MAX_RETRY_AFTER_SECONDS,
    ) -> None:
        """Initialise the processor.

        Args:
            sink: Where observations are delivered. The politeness controller
                in production; a recording double in tests. Typed by the port
                so this does not depend on the controller's concrete type.
            clock: Source of the observation timestamp when a result carries
                none of its own. Injected, never read from the system clock.
            max_retry_after_seconds: Ceiling applied to a ``Retry-After``.
        """
        self._sink = sink
        self._clock = clock if clock is not None else system_clock
        self._max_retry_after_seconds = max_retry_after_seconds

    def process(self, domain: DomainName, result: FetchResult) -> RateFeedback:
        """Classify ``result``, deliver it, and return what was reported.

        Returns the feedback rather than nothing so a caller that wants to
        log or count outcomes does not have to classify them a second time.
        """
        feedback = self.classify(result)
        self._deliver(domain, feedback)
        return feedback

    def process_failure(
        self,
        domain: DomainName,
        error: NetworkError,
        *,
        latency_seconds: float | None = None,
        observed_at: datetime | None = None,
    ) -> RateFeedback:
        """Classify a fetch that produced no response, deliver it, return it.

        Separate from :meth:`process` because the inputs genuinely differ: a
        failure has no status, no headers, and therefore no ``Retry-After``.
        Folding both into one method would mean a signature where half the
        arguments are ``None`` on every call.
        """
        feedback = self.classify_failure(
            error, latency_seconds=latency_seconds, observed_at=observed_at
        )
        self._deliver(domain, feedback)
        return feedback

    def classify(self, result: FetchResult) -> RateFeedback:
        """Return what ``result`` says about its site's tolerable rate.

        Pure: it reads the result and returns a value, delivering nothing.
        Separated from :meth:`process` so the mapping can be tested as a
        table, against fixture results, with no sink in the picture.
        """
        return RateFeedback(
            outcome=_outcome_for_status(result.status_code),
            observed_at=result.fetched_at,
            latency_seconds=result.elapsed_seconds,
            status_code=result.status_code,
            retry_after_seconds=self._retry_after_of(result),
        )

    def classify_failure(
        self,
        error: NetworkError,
        *,
        latency_seconds: float | None = None,
        observed_at: datetime | None = None,
    ) -> RateFeedback:
        """Return what a failed fetch says about its site's tolerable rate."""
        return RateFeedback(
            outcome=_outcome_for_error(error),
            observed_at=observed_at if observed_at is not None else self._clock(),
            latency_seconds=latency_seconds,
        )

    def _deliver(self, domain: DomainName, feedback: RateFeedback) -> None:
        """Hand ``feedback`` to the sink, with any deadline it carries.

        The rate is reported first. Order matters here only in that the
        deadline is the stronger instruction: registering it last means that
        if the sink were ever to fail partway, the crawler would be left
        having slowed down rather than having recorded a deadline it then
        crawled straight through.
        """
        self._sink.record_feedback(domain, feedback)
        if feedback.retry_after_seconds is None:
            return
        until = feedback.observed_at + timedelta(seconds=feedback.retry_after_seconds)
        self._sink.register_retry_after(domain, until)

    def _retry_after_of(self, result: FetchResult) -> float | None:
        """Return the delay ``result``'s ``Retry-After`` asks for, in seconds.

        ``None`` when the header is absent or unreadable. A header the
        crawler cannot parse is treated as no header rather than as zero: a
        malformed value says nothing, and reading it as "retry immediately"
        would turn a site's attempt to slow the crawler down into permission
        to continue at full speed.
        """
        raw = result.header(_RETRY_AFTER)
        if raw is None:
            return None
        seconds = _parse_retry_after(raw, now=result.fetched_at)
        if seconds is None:
            _logger.warning(
                "unreadable retry-after header; ignoring it",
                extra={
                    "url": result.final_url.value,
                    "status_code": result.status_code,
                    "retry_after": raw,
                },
            )
            return None
        # A deadline in the past is a deadline that has already expired, and
        # is recorded as zero rather than dropped: the site did ask, and the
        # accompanying rate decrease is still warranted.
        return min(max(0.0, seconds), self._max_retry_after_seconds)

    def __repr__(self) -> str:
        return f"RateFeedbackProcessor(sink={type(self._sink).__name__})"


def _outcome_for_status(status_code: int) -> RateOutcome:
    """Return what an HTTP status says about a site's tolerable rate."""
    if status_code == _TOO_MANY_REQUESTS:
        return RateOutcome.THROTTLED
    if status_code >= 500:
        return RateOutcome.SERVER_ERROR
    if status_code >= 400:
        return RateOutcome.CLIENT_ERROR
    # 1xx, 2xx, 3xx: the site served the request. A redirect is a site
    # working correctly and cheaply, not a signal to slow down.
    return RateOutcome.SUCCESS


def _outcome_for_error(error: NetworkError) -> RateOutcome:
    """Return what a failed fetch says about a site's tolerable rate.

    Ordered most specific first, because the exception hierarchy is:
    ``FetchTimeoutError`` and the rest all derive from ``NetworkError``, and
    a bare ``isinstance`` against the base would swallow every subclass.
    """
    if isinstance(error, FetchTimeoutError):
        return RateOutcome.TIMEOUT
    if isinstance(error, ResponseTooLargeError | TooManyRedirectsError | BlockedAddressError):
        # The crawler's own limits and refusals. Real failures, but not the
        # site's fault and not evidence about its capacity — slowing down
        # because this crawler declined to connect would be nonsense.
        return RateOutcome.CLIENT_ERROR
    return RateOutcome.SERVER_ERROR


def _parse_retry_after(raw: str, *, now: datetime) -> float | None:
    """Return the seconds a ``Retry-After`` value asks for, or ``None``.

    The header comes in two forms and both are in use: a delay in seconds, or
    an HTTP-date. Supporting only the first would silently ignore every site
    that chose the second, which is the half of the specification that is
    harder to get wrong on the server side and therefore not rare.
    """
    value = raw.strip()
    if not value:
        return None
    try:
        return float(int(value))
    except ValueError:
        pass
    try:
        deadline = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if deadline.tzinfo is None:
        # An HTTP-date is UTC by specification, but a parser handed a
        # malformed one can return a naive value. Comparing it to an aware
        # instant would raise, so it is rejected rather than assumed.
        return None
    return (deadline - now).total_seconds()
