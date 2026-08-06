"""Retry ports: what decides a retry, and where the wait is enforced.

Two protocols, and the split between them is the same one the rest of the
crawler already makes. :class:`RetryPolicy` answers *whether and when*, which
is a judgement. :class:`RetryBackoffSink` receives the wait, which is
enforcement. The application layer asks the first and reports to the second,
and computes nothing in between.

That the wait is enforced by the politeness controller rather than by
something new is the point of the second port. A domain already waits for the
longest of its outstanding constraints — a ``Retry-After``, a ``Crawl-delay``,
its token bucket — and a retry backoff is a fourth constraint of exactly that
shape. Introducing a separate timer would give the crawler two places that
know how to make a domain wait and no single answer to when it may next be
contacted.
"""

from typing import Protocol

from crawler.core.models import FetchFailure, RetryDecision
from crawler.core.value_objects import DomainName


class RetryPolicy(Protocol):
    """Decides whether a failed fetch is attempted again, and after how long.

    The whole of the retry algorithm lives behind this port: which failures
    are transient, how many attempts are permitted, how the delay grows, and
    how it is jittered. Nothing above the port reimplements any of it, and a
    caller that found itself multiplying a delay would be evidence the port
    was drawn in the wrong place.

    **Synchronous, and pure.** A decision is a computation over the failure it
    is handed — no I/O, no clock, no state carried between calls. That is what
    lets the policy be exercised exhaustively in a unit test with no fixture
    at all, and what keeps a retry decision from introducing a suspension
    point into the crawl path. The attempt count it needs arrives on the
    failure, having travelled on the queue entry; the policy stores nothing
    per URL and therefore cannot leak.
    """

    def decide(self, failure: FetchFailure) -> RetryDecision:
        """Return what should happen after ``failure``.

        Implementations must answer for any failure, including one whose
        attempt count already exceeds the permitted maximum — a journal
        recovered from an older build can produce one, and refusing to answer
        would strand the URL rather than give it up.
        """
        ...

    def is_transient_status(self, status_code: int) -> bool:
        """Whether a response carrying ``status_code`` is a failure worth repeating.

        A second question rather than a second argument to :meth:`decide`,
        because the caller has to ask it *earlier*. A response either is a page
        to parse or is a failure to act on, and until that is settled there is
        no failure to hand over. Answering it here rather than at the call site
        is what keeps every status this crawler treats as transient behind one
        port: an orchestrator comparing a status code against a list would be
        the retry algorithm leaking one layer up.

        Implementations must answer ``False`` for every status when retrying is
        switched off, so a node that does not retry hands *every* response to
        the parser exactly as it did before retries existed.
        """
        ...


class RetryBackoffSink(Protocol):
    """Where a retry's backoff is delivered for enforcement.

    A fourth port beside :class:`~crawler.core.interfaces.RateFeedbackSink`
    and :class:`~crawler.core.interfaces.CrawlDelaySink`, for the same reason
    those two are separate from each other: the facts arrive at different
    moments and mean different things. Rate feedback is an observation a
    policy may reinterpret. A ``Crawl-delay`` is a standing instruction from
    the host. A retry backoff is neither — it is this crawler's own decision
    about one moment, applied once and then spent.

    Kept to one method on purpose: the only thing that produces a backoff is
    the crawl orchestrator, and the only thing that enforces one is the
    politeness controller, which satisfies this structurally without knowing
    the port exists.
    """

    def register_retry_backoff(self, domain: DomainName, seconds: float) -> None:
        """Leave ``domain`` alone for at least ``seconds`` from now.

        Implementations are expected to apply this *alongside* the constraints
        they already hold rather than instead of them, so a domain waits for
        the longest of them. A backoff shorter than an outstanding
        ``Retry-After`` must not shorten that deadline: the site's instruction
        outranks the crawler's own scheduling.

        Successive backoffs extend rather than replace: a domain failing
        repeatedly is asking to be left alone for longer each time, and a
        second registration that moved the deadline *earlier* would let a
        flurry of failures reduce the wait.
        """
        ...
