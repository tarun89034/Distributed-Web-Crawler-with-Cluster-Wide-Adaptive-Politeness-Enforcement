"""Benchmark what retrying costs the crawl.

Milestone 18 added one question to the failure path — *should this be tried
again?* — and one write to the politeness controller when the answer is yes.
Everything below answers whether that was affordable, and in what unit.

Four things are measured:

- **The decision itself**, by failure kind. Paid once per failed fetch, which
  is the only path it is on: a successful fetch never builds a
  ``FetchFailure`` and never asks. The regression guard, because this is the
  one figure a future policy change moves.
- **The transient-status check**, which is on the *successful* path too —
  every response that arrives is asked whether its status counts as a
  failure. Rarer to think about and commoner to execute, so it is measured
  separately.
- **Registering the backoff**, the write into the politeness controller, and
  what a domain's fourth brake costs the gate that already had three.
- **The bounded cost of a dead host**: how many requests the crawler spends
  before it gives up, which is the number the whole milestone exists to keep
  finite.

Dependency-free and offline: ``time.perf_counter``, the real policy, the real
politeness controller. No Redis, no sockets, no network.

Run with::

    uv run python scripts/benchmark_retry.py
"""

import time
from datetime import UTC, datetime
from random import Random
from typing import Final

from crawler.core.config import LogFormat, LoggingConfig, RateLimiterConfig, RetryConfig
from crawler.core.exceptions import FetchTimeoutError, NetworkError, TooManyRedirectsError
from crawler.core.logging import configure_logging, get_logger
from crawler.core.models import FetchFailure
from crawler.core.value_objects import URL, DomainName
from crawler.infrastructure.scheduling import (
    ExponentialBackoffRetryPolicy,
    PolitenessController,
)

#: Decisions taken in each timed measurement.
SAMPLES: Final = 200_000

#: Distinct domains the backoff measurement spreads across, so the controller
#: is holding a realistic number of states rather than one hot entry.
DOMAINS: Final = 1_000

NOW: Final = datetime(2026, 8, 6, 12, 0, 0, tzinfo=UTC)

_logger = get_logger("benchmark.retry")


def a_clock() -> datetime:
    """Return a fixed instant; the benchmark measures work, not wall time."""
    return NOW


def a_policy(*, jitter: bool = False) -> ExponentialBackoffRetryPolicy:
    """Return the production policy over production defaults."""
    return ExponentialBackoffRetryPolicy(RetryConfig(jitter=jitter), random=Random(1))


def failures(
    count: int, *, status: int | None = None, error: NetworkError | None = None
) -> list[FetchFailure]:
    """Return ``count`` distinct failures, built ahead so construction is not timed."""
    return [
        FetchFailure(
            url=URL(f"https://site{index % 997}.example/path/{index}"),
            domain=DomainName(f"site{index % 997}.example"),
            attempt_number=(index % 3) + 1,
            status_code=status,
            error=error,
        )
        for index in range(count)
    ]


def measure_decision() -> None:
    """Time one retry decision, by the kind of failure it is about.

    **The regression guard.** Paid once per failed fetch — never on a
    successful one — so its budget is generous by construction: a fetch that
    failed has already spent a network timeout.
    """
    for label, work, policy in (
        ("transient status", failures(SAMPLES, status=503), a_policy()),
        ("permanent status", failures(SAMPLES, status=404), a_policy()),
        ("timeout", failures(SAMPLES, error=FetchTimeoutError("slow")), a_policy()),
        (
            "redirect loop (permanent)",
            failures(SAMPLES, error=TooManyRedirectsError("looping")),
            a_policy(),
        ),
        ("transient status, jittered", failures(SAMPLES, status=503), a_policy(jitter=True)),
    ):
        started = time.perf_counter()
        for failure in work:
            policy.decide(failure)
        elapsed = (time.perf_counter() - started) / len(work)
        _logger.info(
            "retry decision",
            extra={
                "failure": label,
                "samples": len(work),
                "per_decision_us": round(elapsed * 1_000_000, 3),
                "decisions_per_second": round(1 / elapsed),
            },
        )


def measure_status_check() -> None:
    """Time the question asked of *every* response that arrives.

    On the success path as well as the failure path, so its budget is the
    tighter of the two — but it is a tuple membership test against seven
    entries, and the figure is here to keep it that way.
    """
    policy = a_policy()
    statuses = [200, 301, 404, 503] * (SAMPLES // 4)
    started = time.perf_counter()
    for status in statuses:
        policy.is_transient_status(status)
    elapsed = (time.perf_counter() - started) / len(statuses)
    _logger.info(
        "transient-status check",
        extra={
            "samples": len(statuses),
            "per_check_us": round(elapsed * 1_000_000, 3),
            "checks_per_second": round(1 / elapsed),
        },
    )


def measure_backoff_registration() -> None:
    """Time registering a backoff, and reading the gate afterwards.

    Two figures, because they are paid by different things. Registration is
    paid once per scheduled retry; the blocking check is paid once per
    candidate in every dispatch window, which is the far hotter of the two and
    the reason the fourth brake reads no clock unless a deadline exists.
    """
    controller = PolitenessController(
        RateLimiterConfig(
            default_requests_per_second=1_000.0, burst_capacity=1_000, dispatch_lookahead=32
        ),
        clock=a_clock,
    )
    domains = [DomainName(f"site{index}.example") for index in range(DOMAINS)]

    started = time.perf_counter()
    for index in range(SAMPLES):
        controller.register_retry_backoff(domains[index % DOMAINS], 30.0)
    elapsed = (time.perf_counter() - started) / SAMPLES
    _logger.info(
        "register a retry backoff",
        extra={
            "samples": SAMPLES,
            "domains": DOMAINS,
            "per_registration_us": round(elapsed * 1_000_000, 3),
        },
    )

    started = time.perf_counter()
    for index in range(SAMPLES):
        controller.can_dispatch(domains[index % DOMAINS])
    elapsed = (time.perf_counter() - started) / SAMPLES
    _logger.info(
        "gate check with a backoff outstanding",
        extra={
            "samples": SAMPLES,
            "per_check_us": round(elapsed * 1_000_000, 3),
        },
    )

    fresh = PolitenessController(
        RateLimiterConfig(
            default_requests_per_second=1_000.0, burst_capacity=1_000, dispatch_lookahead=32
        ),
        clock=a_clock,
    )
    for domain in domains:
        fresh.can_dispatch(domain)
    started = time.perf_counter()
    for index in range(SAMPLES):
        fresh.can_dispatch(domains[index % DOMAINS])
    elapsed = (time.perf_counter() - started) / SAMPLES
    _logger.info(
        "gate check with no backoff outstanding (the ordinary case)",
        extra={
            "samples": SAMPLES,
            "per_check_us": round(elapsed * 1_000_000, 3),
        },
    )


def measure_dead_host_cost() -> None:
    """Report the requests a permanently unreachable host costs, by budget.

    Not a timing: the figure that matters here is *bounded*, not fast. A
    retry policy whose worst case were unbounded would turn one dead host
    into a crawl that never advances, so this walks the decision chain to
    exhaustion and reports where it stopped.
    """
    for max_attempts in (1, 3, 5, 10):
        policy = ExponentialBackoffRetryPolicy(RetryConfig(max_attempts=max_attempts))
        attempt = 1
        total_wait = 0.0
        while True:
            decision = policy.decide(
                FetchFailure(
                    url=URL("https://dead.example/page"),
                    domain=DomainName("dead.example"),
                    attempt_number=attempt,
                    error=FetchTimeoutError("unreachable"),
                )
            )
            if not decision.should_retry:
                break
            total_wait += decision.delay_seconds
            attempt += 1
        _logger.info(
            "cost of a permanently dead host",
            extra={
                "max_attempts": max_attempts,
                "requests_spent": attempt,
                "total_backoff_seconds": round(total_wait, 1),
                "give_up_reason": decision.reason,
            },
        )


def main() -> None:
    """Run every measurement."""
    configure_logging(LoggingConfig(level="INFO", format=LogFormat.JSON))

    _logger.info("retry benchmark")
    _logger.info("-- the cost paid on the failure path --")
    measure_decision()
    _logger.info("-- the cost paid on every response --")
    measure_status_check()
    _logger.info("-- the cost paid by the politeness gate --")
    measure_backoff_registration()
    _logger.info("-- the bound --")
    measure_dead_host_cost()
    _logger.info("retry benchmark complete")


if __name__ == "__main__":
    main()
