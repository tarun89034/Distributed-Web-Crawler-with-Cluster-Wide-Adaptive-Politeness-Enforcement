"""Benchmark what canonical URL handling costs the crawl.

Milestone 20 added one question to the parse path — *may this claim be
believed?* — and, when the answer is yes, one deduplication call and one
routing call for the URL it named. Everything below answers whether that was
affordable, and in what unit.

Four things are measured:

- **The decision itself, by branch.** Paid once per page that carries a
  ``<link rel="canonical">``, which on the real web is most of them. The
  three branches are reported apart because they are taken at wildly
  different rates, and a cost that only showed up in an average would hide
  behind the two rare ones.
- **A realistic mix**, weighted the way the web is: nearly every claim names
  the page itself. This is the figure to quote for "what canonical handling
  costs per page".
- **What a rejection costs**, which is dominated by the log record rather
  than the comparison. Refusing a claim is the one branch that writes, and
  the write is roughly forty times the decision — irrelevant while
  rejections are rare, and worth knowing before a host that emits them in
  volume is diagnosed as something else.
- **The amplification bound.** A page may introduce at most one URL, on its
  own host. Not a timing: the point is that the number is one.

Dependency-free and offline: ``time.perf_counter`` and the real policy. The
policy has no collaborators to stub — no clock, no cache, no store — which is
the same property that makes its security rule auditable.

The timed loops silence the adapter's own logger. Otherwise the cross-host
measurement reports the cost of writing a log line and calls it the cost of
comparing two strings, which is how a benchmark comes to mislead the person
who trusts it most.

Run with::

    uv run python scripts/benchmark_canonical.py
"""

import logging
import time
from typing import Final

from crawler.core.config import LogFormat, LoggingConfig
from crawler.core.logging import configure_logging, get_logger
from crawler.core.value_objects import URL
from crawler.infrastructure.http import SameHostCanonicalPolicy

#: Decisions taken in each timed measurement.
SAMPLES: Final = 200_000

#: Distinct hosts the measurements spread across, so the figures are not one
#: string comparison the CPU has learned by heart.
HOSTS: Final = 1_000

#: Links on a representative page, for the amplification comparison.
LINKS_PER_PAGE: Final = 50

#: Roughly how the web distributes canonical claims: almost all pages that
#: carry the tag name themselves. Used for the weighted mix.
MIX: Final = (("self", 95), ("same-host", 4), ("cross-host", 1))

#: The adapter's logger, silenced while the decision itself is being timed.
_POLICY_LOGGER: Final = "crawler.infrastructure.http.canonical_policy"

_logger = get_logger("benchmark.canonical")


def _pair(kind: str, index: int) -> tuple[URL, URL]:
    """Return one source/declared pair exercising branch ``kind``."""
    source = URL(f"https://host{index:04d}.example/page/{index}")
    match kind:
        case "self":
            declared = URL(f"https://host{index:04d}.example/page/{index}")
        case "same-host":
            declared = URL(f"https://host{index:04d}.example/canonical/{index}")
        case _:
            declared = URL(f"https://other{index:04d}.example/victim/{index}")
    return source, declared


def _time(pairs: list[tuple[URL, URL]]) -> float:
    """Return the mean seconds per decision over ``SAMPLES`` evaluations."""
    policy = SameHostCanonicalPolicy()
    for source, declared in pairs[:100]:
        policy.evaluate(source_url=source, declared_url=declared)

    started = time.perf_counter()
    for index in range(SAMPLES):
        source, declared = pairs[index % len(pairs)]
        policy.evaluate(source_url=source, declared_url=declared)
    return (time.perf_counter() - started) / SAMPLES


def measure_decision() -> None:
    """Time each branch of the policy separately, with the log write excluded."""
    logging.getLogger(_POLICY_LOGGER).setLevel(logging.CRITICAL)
    try:
        for kind in ("self", "same-host", "cross-host"):
            elapsed = _time([_pair(kind, index) for index in range(HOSTS)])
            _logger.info(
                "canonical decision",
                extra={
                    "branch": kind,
                    "samples": SAMPLES,
                    "per_decision_us": round(elapsed * 1_000_000, 3),
                    "decisions_per_second": round(1 / elapsed),
                },
            )
    finally:
        logging.getLogger(_POLICY_LOGGER).setLevel(logging.NOTSET)


def measure_realistic_mix() -> None:
    """Time the branches in the proportion the web actually produces them.

    The figure to quote. A crawler does not meet the three branches equally:
    the overwhelming majority of claims are a page naming itself, and that is
    the branch that decides what the feature costs per page.
    """
    pairs: list[tuple[URL, URL]] = []
    index = 0
    for kind, weight in MIX:
        for _ in range(weight * HOSTS // 100):
            pairs.append(_pair(kind, index))
            index += 1

    logging.getLogger(_POLICY_LOGGER).setLevel(logging.CRITICAL)
    try:
        elapsed = _time(pairs)
    finally:
        logging.getLogger(_POLICY_LOGGER).setLevel(logging.NOTSET)

    _logger.info(
        "canonical decision, weighted mix",
        extra={
            "mix": {kind: f"{weight}%" for kind, weight in MIX},
            "samples": SAMPLES,
            "per_page_us": round(elapsed * 1_000_000, 3),
            "pages_per_second": round(1 / elapsed),
        },
    )


def measure_rejection_logging() -> None:
    """Report what refusing a claim costs *including* its log record.

    The one branch that writes. Reported separately rather than folded into
    the decision figure, because the two answer different questions: what the
    check costs, and what a host emitting cross-host claims in volume costs.
    """
    elapsed = _time([_pair("cross-host", index) for index in range(HOSTS)])
    _logger.info(
        "canonical rejection, including the log record",
        extra={
            "samples": SAMPLES,
            "per_rejection_us": round(elapsed * 1_000_000, 3),
            "rejections_per_second": round(1 / elapsed),
        },
    )


def measure_amplification_bound() -> None:
    """Report how many URLs one page can introduce through each channel.

    Not a timing. The property this reports is that a canonical claim is the
    *narrower* of a page's two channels into the frontier — one URL against
    fifty — and that the one it can introduce is confined to the page's own
    host. Both are bounds, and both are why the amplification threat is the
    least interesting of the four this milestone considered.
    """
    logging.getLogger(_POLICY_LOGGER).setLevel(logging.CRITICAL)
    try:
        policy = SameHostCanonicalPolicy()
        source = URL("https://page.example/a")
        honoured = policy.evaluate(
            source_url=source, declared_url=URL("https://page.example/canonical")
        )
        refused = policy.evaluate(source_url=source, declared_url=URL("https://victim.example/x"))
    finally:
        logging.getLogger(_POLICY_LOGGER).setLevel(logging.NOTSET)

    _logger.info(
        "urls one page can introduce",
        extra={
            "via_anchor_links": LINKS_PER_PAGE,
            "via_canonical_same_host": 1 if honoured.honoured else 0,
            "via_canonical_foreign_host": 1 if refused.honoured else 0,
        },
    )


def main() -> None:
    """Run every measurement."""
    configure_logging(LoggingConfig(level="INFO", format=LogFormat.JSON))

    _logger.info("canonical benchmark")
    _logger.info("-- the cost paid per claim, by branch --")
    measure_decision()
    _logger.info("-- the cost paid per page, weighted as the web is --")
    measure_realistic_mix()
    _logger.info("-- what a refusal costs, log record included --")
    measure_rejection_logging()
    _logger.info("-- the bound --")
    measure_amplification_bound()
    _logger.info("canonical benchmark complete")


if __name__ == "__main__":
    main()
