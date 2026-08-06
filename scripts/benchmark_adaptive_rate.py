"""Benchmark adaptive crawl rate control (AIMD).

Unlike the other benchmarks in this directory, the interesting numbers here
are not microseconds. Adaptive control is cheap by construction — a handful
of arithmetic per response, measured below and negligible — so what actually
matters is whether it *works*: how quickly it finds a site's limit, how much
throughput it sustains once it has, and how much of the site's capacity it
wastes on requests that get refused.

Four things are measured, against simulated servers with a known capacity so
there is a right answer to compare against:

- **Convergence speed** — responses needed before the rate first lands
  within 10% of the site's real limit, from below and from above. The
  settled figure is the *mean* of the final window, because a converged AIMD
  rate is a sawtooth and its last sample says only where the run stopped.
- **Steady-state throughput** — requests actually served, not requested. A
  fixed-rate crawler pointed at a slower site does not achieve its
  configured rate; it achieves the site's capacity and wastes the rest on
  refusals. The number adaptation exists to raise.
- **429 reduction** — refusals during convergence, after it, and against a
  fixed-rate crawler over the whole run. The number adaptation exists to
  lower, and the one a site operator would care about.
- **Average latency** — mean response time across the run. Falls as the rate
  converges, because an overloaded server is a slow one.

A fixed-rate crawler is run against the same servers for comparison, because
"AIMD converged" means little without "and the alternative did not".

Dependency-free: ``time.perf_counter`` and the project's own structured
logging, no benchmark framework, no network. Every server is a model.

Run with::

    uv run python scripts/benchmark_adaptive_rate.py
"""

import logging
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Final

from crawler.core.config import LogFormat, LoggingConfig, RateLimiterConfig
from crawler.core.domain import RateOutcome
from crawler.core.logging import configure_logging, get_logger
from crawler.core.models import FetchResult, RateFeedback
from crawler.core.value_objects import URL, DomainName
from crawler.infrastructure.scheduling import RateController

NOW: Final = datetime(2026, 8, 5, 12, 0, 0, tzinfo=UTC)
SITE: Final = DomainName("example.com")
REQUESTS: Final = 600
WINDOW: Final = 100
THROUGHPUT_SAMPLES: Final = 200_000

_logger = get_logger("benchmark.adaptive_rate")


def a_clock() -> datetime:
    """Return a fixed instant; the benchmark measures work, not wall time."""
    return NOW


def settings(**overrides: float | int | bool) -> RateLimiterConfig:
    """Return rate settings with the shipped defaults, minus any overrides."""
    base: dict[str, float | int | bool] = {
        "default_requests_per_second": 1.0,
        "burst_capacity": 5,
        "dispatch_lookahead": 32,
        "adaptive": True,
        "minimum_requests_per_second": 0.05,
        "maximum_requests_per_second": 10.0,
        "increase_step": 0.1,
        "decrease_multiplier": 0.5,
        "successes_before_increase": 5,
        "latency_threshold_seconds": 2.0,
    }
    base.update(overrides)
    return RateLimiterConfig(**base)  # type: ignore[arg-type]


@dataclass
class Server:
    """A site that refuses above a known capacity, and slows as it strains."""

    capacity: float
    overload_status: int = 429
    latency_seconds: float = 0.08
    overload_latency_seconds: float = 1.2
    served: int = 0
    refused: int = 0
    latency_total: float = 0.0
    log: list[bool] = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        self.log = []

    def respond(self, rate: float, *, at: datetime) -> FetchResult:
        """Return what the site answers when crawled at ``rate``."""
        overloaded = rate > self.capacity
        latency = self.overload_latency_seconds if overloaded else self.latency_seconds
        self.latency_total += latency
        self.log.append(overloaded)
        if overloaded:
            self.refused += 1
            status = self.overload_status
        else:
            self.served += 1
            status = 200
        address = URL("https://example.com/page")
        return FetchResult(
            requested_url=address,
            final_url=address,
            status_code=status,
            headers={},
            body=b"",
            content_type="text/html",
            content_length=0,
            elapsed_seconds=latency,
            fetched_at=at,
        )

    @property
    def requests(self) -> int:
        """How many requests the site answered, in any way."""
        return self.served + self.refused

    @property
    def mean_latency(self) -> float:
        """Average response time across the run."""
        return 0.0 if self.requests == 0 else self.latency_total / self.requests

    def refusals_in(self, start: int, end: int) -> int:
        """How many requests in ``log[start:end]`` were refused."""
        return sum(self.log[start:end])


def classify(result: FetchResult) -> RateFeedback:
    """Return the observation a response implies.

    A local copy of the production mapping's essentials, so the benchmark
    measures the controller rather than the processor's header parsing.
    """
    if result.status_code == 429:
        outcome = RateOutcome.THROTTLED
    elif result.status_code >= 500:
        outcome = RateOutcome.SERVER_ERROR
    elif result.status_code >= 400:
        outcome = RateOutcome.CLIENT_ERROR
    else:
        outcome = RateOutcome.SUCCESS
    return RateFeedback(
        outcome=outcome,
        observed_at=result.fetched_at,
        latency_seconds=result.elapsed_seconds,
        status_code=result.status_code,
    )


def crawl(controller: RateController, server: Server, *, requests: int) -> list[float]:
    """Drive the closed loop and return the rate after each response."""
    trace: list[float] = []
    moment = NOW
    for _ in range(requests):
        rate = controller.current_rate(SITE)
        controller.record(SITE, classify(server.respond(rate, at=moment)))
        trace.append(controller.current_rate(SITE))
        moment += timedelta(seconds=1)
    return trace


def crawl_fixed(server: Server, rate: float, *, requests: int) -> None:
    """Drive a fixed-rate crawler, for comparison."""
    moment = NOW
    for _ in range(requests):
        server.respond(rate, at=moment)
        moment += timedelta(seconds=1)


def convergence_point(trace: list[float], capacity: float, *, tolerance: float = 0.1) -> int | None:
    """Return the first index at which the rate lands within ``tolerance``."""
    for index, rate in enumerate(trace):
        if abs(rate - capacity) <= capacity * tolerance:
            return index
    return None


def report_convergence(capacity: float, start: float, label: str) -> None:
    """Report how many responses it took to find a site's limit.

    ``settled`` is the mean of the final window rather than the last value.
    A converged AIMD rate is a *sawtooth* — it climbs by a step, overshoots,
    halves, climbs again — so the final sample says only where in the tooth
    the run happened to stop. The mean is what the site actually experiences.
    """
    server = Server(capacity=capacity)
    controller = RateController(settings(default_requests_per_second=start), clock=a_clock)
    trace = crawl(controller, server, requests=REQUESTS)
    found = convergence_point(trace, capacity)
    settled = sum(trace[-WINDOW:]) / WINDOW

    _logger.info(
        "%-30s capacity=%5.2f  start=%5.2f  converged_in=%s responses  settled=%5.2f (%5.1f%%)",
        label,
        capacity,
        start,
        "  never" if found is None else f"{found + 1:6d}",
        settled,
        settled / capacity * 100,
    )


def report_throughput(capacity: float) -> None:
    """Report requests actually *served*, adaptive against a fixed rate.

    Served, not requested. A fixed-rate crawler pointed at a site slower than
    its configured rate does not achieve that rate — it achieves the site's
    capacity and wastes the difference on refusals. Reporting the requested
    rate would credit it with throughput it never got.
    """
    adaptive_server = Server(capacity=capacity)
    controller = RateController(settings(default_requests_per_second=0.5), clock=a_clock)
    trace = crawl(controller, adaptive_server, requests=REQUESTS)
    settled = sum(trace[-WINDOW:]) / WINDOW

    # A fixed-rate crawler at the shipped default, which is what a deployment
    # gets when it cannot know a site's capacity in advance.
    fixed_server = Server(capacity=capacity)
    crawl_fixed(fixed_server, 1.0, requests=REQUESTS)

    _logger.info(
        "%-30s capacity=%5.2f  adaptive: rate=%5.2f served=%3d/%d (%5.1f%%)  "
        "fixed(1.00): served=%3d/%d (%5.1f%%)",
        "steady-state throughput",
        capacity,
        settled,
        adaptive_server.served,
        REQUESTS,
        adaptive_server.served / REQUESTS * 100,
        fixed_server.served,
        REQUESTS,
        fixed_server.served / REQUESTS * 100,
    )


def report_refusal_reduction(capacity: float) -> None:
    """Report refusals during convergence, after it, and against a fixed rate.

    The early window is deliberately short. AIMD retreats multiplicatively,
    so a crawler starting far above a site's capacity is back under it within
    a handful of responses — measuring "early" over a hundred requests would
    average the whole convergence away and understate what was avoided.
    """
    early_window = 20
    server = Server(capacity=capacity)
    controller = RateController(settings(default_requests_per_second=4.0), clock=a_clock)
    crawl(controller, server, requests=REQUESTS)

    early = server.refusals_in(0, early_window)
    late = server.refusals_in(REQUESTS - WINDOW, REQUESTS)
    fixed = Server(capacity=capacity)
    crawl_fixed(fixed, 4.0, requests=REQUESTS)

    _logger.info(
        "%-30s capacity=%5.2f  first %d: %5.1f%% refused  last %d: %5.1f%% refused  "
        "whole run: %3d vs fixed(4.00) %3d  (%5.1f%% fewer)",
        "429 reduction",
        capacity,
        early_window,
        early / early_window * 100,
        WINDOW,
        late / WINDOW * 100,
        server.refused,
        fixed.refused,
        (fixed.refused - server.refused) / fixed.refused * 100,
    )


def report_latency(capacity: float) -> None:
    """Report mean response time, adaptive against fixed-rate."""
    adaptive_server = Server(capacity=capacity)
    controller = RateController(settings(default_requests_per_second=4.0), clock=a_clock)
    crawl(controller, adaptive_server, requests=REQUESTS)

    fixed_server = Server(capacity=capacity)
    crawl_fixed(fixed_server, 4.0, requests=REQUESTS)

    _logger.info(
        "%-30s capacity=%5.2f  adaptive=%6.3f s  fixed(4.00)=%6.3f s  %5.1f%% faster",
        "average latency",
        capacity,
        adaptive_server.mean_latency,
        fixed_server.mean_latency,
        (fixed_server.mean_latency - adaptive_server.mean_latency)
        / fixed_server.mean_latency
        * 100,
    )


def report_cost() -> None:
    """Report the per-observation cost of the control loop itself."""
    controller = RateController(settings(), clock=a_clock)
    success = RateFeedback(
        outcome=RateOutcome.SUCCESS, observed_at=NOW, latency_seconds=0.1, status_code=200
    )

    start = time.perf_counter()
    for _ in range(THROUGHPUT_SAMPLES):
        controller.record(SITE, success)
    elapsed = time.perf_counter() - start
    _logger.info(
        "%-30s n=%7d  %8.3f us/observation  %10.0f observations/s",
        "control loop cost",
        THROUGHPUT_SAMPLES,
        elapsed / THROUGHPUT_SAMPLES * 1_000_000,
        THROUGHPUT_SAMPLES / elapsed,
    )

    lookup = RateController(settings(), clock=a_clock)
    lookup.record(SITE, success)
    start = time.perf_counter()
    for _ in range(THROUGHPUT_SAMPLES):
        lookup.current_rate(SITE)
    elapsed = time.perf_counter() - start
    _logger.info(
        "%-30s n=%7d  %8.3f us/lookup      %10.0f lookups/s",
        "rate lookup cost",
        THROUGHPUT_SAMPLES,
        elapsed / THROUGHPUT_SAMPLES * 1_000_000,
        THROUGHPUT_SAMPLES / elapsed,
    )


def report_many_domains(count: int) -> None:
    """Report the cost of holding independent state for many sites."""
    controller = RateController(settings(), clock=a_clock)
    domains = [DomainName(f"site-{index:05d}.example.com") for index in range(count)]
    success = RateFeedback(outcome=RateOutcome.SUCCESS, observed_at=NOW, latency_seconds=0.1)

    start = time.perf_counter()
    for domain in domains:
        controller.record(domain, success)
    elapsed = time.perf_counter() - start
    _logger.info(
        "%-30s n=%7d  %8.3f us/domain      tracked=%d",
        "independent per-domain state",
        count,
        elapsed / count * 1_000_000,
        controller.tracked_domains,
    )


def main() -> None:
    """Run every phase and report."""
    # The controller logs a line per adjustment, and a converging crawl makes
    # hundreds; quietened so the measurements are readable rather than buried.
    configure_logging(LoggingConfig(level="WARNING", format=LogFormat.TEXT))
    _logger.setLevel(logging.INFO)
    _logger.info("adaptive crawl rate control (AIMD) benchmark")

    _logger.info("-- convergence speed (responses to reach +/-10%% of capacity) --")
    for capacity in (0.5, 2.0, 6.0):
        report_convergence(capacity, start=1.0, label="converge from default")
    report_convergence(2.0, start=0.1, label="converge from below")
    report_convergence(2.0, start=8.0, label="converge from above")

    _logger.info("-- steady-state throughput --")
    for capacity in (0.5, 2.0, 6.0):
        report_throughput(capacity)

    _logger.info("-- refusal reduction --")
    for capacity in (0.5, 2.0):
        report_refusal_reduction(capacity)

    _logger.info("-- average latency --")
    for capacity in (0.5, 2.0):
        report_latency(capacity)

    _logger.info("-- cost of the control loop --")
    report_cost()
    for count in (10_000, 100_000):
        report_many_domains(count)


if __name__ == "__main__":
    main()
