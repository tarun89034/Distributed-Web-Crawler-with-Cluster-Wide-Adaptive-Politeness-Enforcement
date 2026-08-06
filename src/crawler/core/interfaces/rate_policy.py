"""Rate policy port.

Splits *how fast a domain should be crawled* from *how that rate is
enforced*. The policy decides the number; the token bucket in the politeness
controller enforces it. Keeping them apart means an adaptive policy can be
introduced without touching the enforcement mechanism, and the enforcement
mechanism can be tested without any policy at all.
"""

from datetime import datetime
from typing import Protocol

from crawler.core.exceptions import NetworkError
from crawler.core.models import FetchResult, RateFeedback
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


class RateFeedbackSink(Protocol):
    """Where an observation about a domain is delivered.

    Two methods, because a response carries two separable instructions and
    they are enforced by different mechanisms. *How fast should this domain
    be crawled from now on* is a rate, adjusted by the policy and enforced by
    a token bucket. *May this domain be contacted before some instant* is a
    deadline, enforced outright and outranking any number of tokens.

    A site sending ``429`` with a ``Retry-After`` has answered both at once,
    which is why anything translating responses into feedback needs both
    calls rather than one. Expressing that as a port means the translation
    can be tested against a recording double, and means it does not depend on
    the politeness controller's concrete type — the controller satisfies this
    structurally, without knowing the port exists.
    """

    def record_feedback(self, domain: DomainName, feedback: RateFeedback) -> None:
        """Report an observation about ``domain`` to the rate policy."""
        ...

    def register_retry_after(self, domain: DomainName, until: datetime) -> None:
        """Refuse dispatch for ``domain`` until ``until``.

        Implementations are expected to treat a deadline already in the past
        as no deadline, so a stale header cannot wedge a domain permanently.
        """
        ...


class CrawlDelaySink(Protocol):
    """Where a host's stated ``Crawl-delay`` is delivered.

    A third port beside :class:`RateFeedbackSink` rather than a third method
    on it, because the two carry facts of different kinds and arrive at
    different moments. Rate feedback is an *observation* about a response,
    produced once per fetch and interpreted by a policy that may ignore it. A
    crawl delay is an *instruction* published by the site, read once per
    ``robots.txt`` and not open to interpretation — the same standing the
    ``Retry-After`` deadline has, and enforced the same way.

    Kept narrow on purpose: the only thing that needs this is whatever holds a
    robots verdict, and the only thing that implements it is the politeness
    controller, which satisfies it structurally without knowing the port
    exists.
    """

    def register_crawl_delay(self, domain: DomainName, seconds: float | None) -> None:
        """Require at least ``seconds`` between dispatches for ``domain``.

        ``None`` clears any delay held, which is what a host that has stopped
        publishing one is asking for.

        Implementations are expected to apply this *alongside* the rate they
        already enforce rather than instead of it, so a domain waits for the
        longest of its outstanding constraints. A site asking for one request
        every thirty seconds has not thereby permitted a burst of five.
        """
        ...


class RateFeedbackReporter(Protocol):
    """Turns a completed fetch into an observation about its site.

    The crawl loop has a response, or an exception, and needs the rate
    controller to learn from it. *What a response means* — whether a ``503``
    is congestion, whether a redirect limit says anything about capacity — is
    a classification with one right answer and exactly one implementation, and
    it lives in infrastructure alongside the controller it feeds.

    This port exists so the orchestration layer can hand over the observation
    without naming that implementation, and without re-deriving the meaning of
    a status code on its own. A second classifier in the application layer is
    precisely the duplication the split is there to prevent.

    Deliberately two methods, matching the two things that can come back from
    a fetch: a response, or nothing at all. A failure has no status, no
    headers, and therefore no ``Retry-After``, so folding them together would
    give a signature whose arguments are ``None`` on half its calls.
    """

    def process(self, domain: DomainName, result: FetchResult) -> RateFeedback:
        """Classify a completed response, deliver it, and return the verdict."""
        ...

    def process_failure(
        self,
        domain: DomainName,
        error: NetworkError,
        *,
        latency_seconds: float | None = None,
        observed_at: datetime | None = None,
    ) -> RateFeedback:
        """Classify a fetch that produced no response, deliver it, return it."""
        ...
