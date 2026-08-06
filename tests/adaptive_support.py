"""Helpers for the adaptive rate control tests.

Two things make this suite deterministic, and both are deliberate.

**There is no timing.** Every clock is injected and every observation is
handed to the controller by a test. A "slow server" is one whose simulated
responses carry a large ``elapsed_seconds``, not one that actually takes
time; a ``429`` storm is a sequence of constructed results, not a server.
Nothing sleeps, and no assertion compares a measured duration to a bound.

**The servers are models, not mocks.** :class:`SimulatedServer` decides what
to answer from the rate it is being asked to serve, so driving the controller
against one is a genuine closed loop: the rate affects the responses, and the
responses affect the rate. That is what makes convergence something the tests
can observe rather than something they assert about a fixed script.
"""

import itertools
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Final

from crawler.core.config import RateLimiterConfig
from crawler.core.domain import RateOutcome
from crawler.core.models import FetchResult, RateFeedback
from crawler.core.value_objects import URL, DomainName
from crawler.infrastructure.scheduling import RateController, RateFeedbackProcessor

#: Fixed origin for every timeline in these tests.
START: Final = datetime(2026, 8, 5, 15, 0, 0, tzinfo=UTC)

#: A domain used wherever the identity does not matter.
SITE: Final = DomainName("example.com")


class FakeClock:
    """A clock a test moves by hand."""

    __slots__ = ("_now",)

    def __init__(self, start: datetime = START) -> None:
        self._now = start

    def __call__(self) -> datetime:
        return self._now

    def advance(self, seconds: float) -> datetime:
        """Move time forward and return the new instant."""
        self._now += timedelta(seconds=seconds)
        return self._now


def a_config(
    *,
    rate: float = 1.0,
    minimum: float = 0.1,
    maximum: float = 5.0,
    step: float = 0.1,
    multiplier: float = 0.5,
    successes: int = 3,
    latency_threshold: float = 2.0,
    burst: int = 5,
) -> RateLimiterConfig:
    """Return rate settings with small, test-sized thresholds."""
    return RateLimiterConfig(
        default_requests_per_second=rate,
        burst_capacity=burst,
        dispatch_lookahead=8,
        adaptive=True,
        minimum_requests_per_second=minimum,
        maximum_requests_per_second=maximum,
        increase_step=step,
        decrease_multiplier=multiplier,
        successes_before_increase=successes,
        latency_threshold_seconds=latency_threshold,
    )


def a_controller(clock: FakeClock | None = None, **config: float | int) -> RateController:
    """Return a controller over a test-sized configuration."""
    return RateController(
        a_config(**config),  # type: ignore[arg-type]
        clock=clock if clock is not None else FakeClock(),
    )


def feedback(
    outcome: RateOutcome = RateOutcome.SUCCESS,
    *,
    latency: float | None = 0.1,
    status: int | None = None,
    retry_after: float | None = None,
    at: datetime = START,
) -> RateFeedback:
    """Return one observation, defaulting to a prompt success."""
    return RateFeedback(
        outcome=outcome,
        observed_at=at,
        latency_seconds=latency,
        status_code=status,
        retry_after_seconds=retry_after,
    )


def a_result(
    status: int = 200,
    *,
    latency: float = 0.1,
    retry_after: str | None = None,
    url: str = "https://example.com/page",
    at: datetime = START,
) -> FetchResult:
    """Return a fetch result, as the fetcher would have produced one."""
    headers = {"content-type": "text/html"}
    if retry_after is not None:
        headers["retry-after"] = retry_after
    address = URL(url)
    return FetchResult(
        requested_url=address,
        final_url=address,
        status_code=status,
        headers=headers,
        body=b"<html></html>",
        content_type="text/html",
        content_length=13,
        elapsed_seconds=latency,
        fetched_at=at,
    )


class RecordingSink:
    """A :class:`RateFeedbackSink` that remembers what it was told.

    Satisfies the port structurally, like every other double here. It exists
    so the processor's two responsibilities — reporting an outcome and
    registering a deadline — can be observed separately, which is the whole
    point of their being two calls.
    """

    __slots__ = ("deadlines", "observations")

    def __init__(self) -> None:
        self.observations: list[tuple[DomainName, RateFeedback]] = []
        self.deadlines: list[tuple[DomainName, datetime]] = []

    def record_feedback(self, domain: DomainName, feedback: RateFeedback) -> None:
        """Record an observation about ``domain``."""
        self.observations.append((domain, feedback))

    def register_retry_after(self, domain: DomainName, until: datetime) -> None:
        """Record a deadline held against ``domain``."""
        self.deadlines.append((domain, until))

    @property
    def outcomes(self) -> list[RateOutcome]:
        """Every outcome reported, in order."""
        return [item.outcome for _, item in self.observations]


@dataclass
class SimulatedServer:
    """A site that answers according to how hard it is being crawled.

    The closed loop the convergence tests need. A server holds a ``capacity``
    — the rate above which it starts refusing — and answers each request by
    comparing the rate it is currently being asked to serve against it.
    Because the controller's rate is what determines the next request, and
    the response determines the next rate, driving this produces the real
    feedback dynamics rather than a fixed script that only looks like them.

    ``tolerance`` softens the edge: a server does not fall over the instant
    it is exceeded, and modelling a hard cliff would make convergence look
    tidier than it is.

    Attributes:
        capacity: Requests per second the site serves happily.
        overload_status: What it answers when exceeded.
        latency_seconds: How long a comfortable response takes.
        overload_latency_seconds: How long a strained one takes.
        retry_after: Seconds it asks for when exceeded, or ``None``.
        tolerance: Fraction above capacity tolerated before refusing.
    """

    capacity: float
    overload_status: int = 429
    latency_seconds: float = 0.1
    overload_latency_seconds: float = 0.5
    retry_after: float | None = None
    tolerance: float = 0.0
    served: int = field(default=0, init=False)
    refused: int = field(default=0, init=False)
    total_latency: float = field(default=0.0, init=False)

    def respond(self, rate: float, *, at: datetime = START) -> FetchResult:
        """Return what the site answers when crawled at ``rate``."""
        if rate > self.capacity * (1.0 + self.tolerance):
            self.refused += 1
            self.total_latency += self.overload_latency_seconds
            return a_result(
                self.overload_status,
                latency=self.overload_latency_seconds,
                retry_after=None if self.retry_after is None else str(int(self.retry_after)),
                at=at,
            )
        self.served += 1
        self.total_latency += self.latency_seconds
        return a_result(200, latency=self.latency_seconds, at=at)

    @property
    def requests(self) -> int:
        """How many requests the site has answered, in any way."""
        return self.served + self.refused

    @property
    def refusal_rate(self) -> float:
        """Fraction of requests refused, or ``0.0`` if none were made."""
        return 0.0 if self.requests == 0 else self.refused / self.requests

    @property
    def mean_latency(self) -> float:
        """Average response time across every request answered."""
        return 0.0 if self.requests == 0 else self.total_latency / self.requests


def drive(
    controller: RateController,
    server: SimulatedServer,
    *,
    domain: DomainName = SITE,
    requests: int,
    clock: FakeClock | None = None,
    interval_seconds: float = 1.0,
) -> list[float]:
    """Crawl ``server`` for ``requests``, returning the rate after each one.

    The loop a real crawler runs, minus the network: ask the controller how
    fast this domain may be crawled, make a request at that rate, feed the
    response back. The returned trace is what convergence is read from.
    """
    sink = RecordingSink()
    processor = RateFeedbackProcessor(sink, clock=clock if clock is not None else FakeClock())
    trace: list[float] = []
    moment = START
    for _ in range(requests):
        rate = controller.current_rate(domain)
        result = server.respond(rate, at=moment)
        controller.record(domain, processor.classify(result))
        trace.append(controller.current_rate(domain))
        moment += timedelta(seconds=interval_seconds)
        if clock is not None:
            clock.advance(interval_seconds)
    return trace


def rates(trace: list[float], *, last: int) -> list[float]:
    """Return the final ``last`` entries of a rate trace."""
    return trace[-last:]


def swings(trace: list[float]) -> Iterator[float]:
    """Yield the absolute change between consecutive rates in ``trace``."""
    for previous, current in itertools.pairwise(trace):
        yield abs(current - previous)
