"""CLI entry point.

Exposed as the ``crawler`` console script. Six commands, each answering a
question an operator actually asks:

===============  ============================================================
check-config     Does the configuration load?
validate         Is this node fit to start, and is anything questionable?
serve            Run the node until told to stop.
crawl            Run the node, starting from seeds given on the command line.
status           What does this node currently think is true?
ring             Where does the keyspace sit?
===============  ============================================================

``crawl`` is ``serve`` with seeds appended, and deliberately nothing more.
Both run the same node with the same loop; the only difference is where the
starting URLs come from, and they end up in the same place by the same route.
A separate command that started the crawler a *different* way would be a
second startup path to keep correct, and the one an operator uses in an
incident is always the one that has been exercised least.

Output goes to stdout as plain text, and diagnostics go to the log. That
split is deliberate: the log is structured JSON aimed at a collector, and a
human running ``crawler validate`` over SSH wants columns rather than a
single-line JSON object per finding.

Exit codes are the contract these commands are used through, since most of
their callers are shell scripts rather than people:

===  ========================================================================
0    Everything asked for succeeded.
1    A check failed, or the node could not start.
2    The command line itself was wrong (argparse's own code).
===  ========================================================================
"""

import argparse
import asyncio
import contextlib
import signal
import sys
from collections.abc import Sequence
from typing import Final

from crawler import __version__
from crawler.bootstrap import build_composition_root
from crawler.bootstrap.composition import CompositionRoot
from crawler.bootstrap.diagnostics import ConfigurationDiagnostics
from crawler.bootstrap.lifecycle import GracefulShutdown
from crawler.bootstrap.validation import StartupValidator, describe
from crawler.core.exceptions import CrawlerError
from crawler.core.logging import get_logger
from crawler.core.models import RingSnapshot
from crawler.infrastructure.observability import render_text
from crawler.presentation.status import RingVisualizer

_logger = get_logger(__name__)

EXIT_OK: Final = 0
EXIT_FAILED: Final = 1

#: Signals that mean "stop". ``SIGTERM`` is what an orchestrator sends and is
#: the one that matters in production; ``SIGINT`` is Ctrl-C and is the one
#: that matters while developing. Both get the same orderly stop, because a
#: shutdown path only exercised in production is one nobody has tested.
_STOP_SIGNALS: Final = ("SIGTERM", "SIGINT")


def build_parser() -> argparse.ArgumentParser:
    """Return the top-level argument parser for the ``crawler`` command."""
    parser = argparse.ArgumentParser(
        prog="crawler",
        description="Distributed web crawler node control.",
        # Every command is configured entirely through `CRAWLER_*` environment
        # variables, so a help page with no examples leaves a reader knowing
        # the verbs and not how to invoke any of them.
        epilog=(
            "examples:\n"
            "  crawler validate --show-config          every effective setting, secrets withheld\n"
            "  crawler validate                        is this node fit to start? exit 1 if not\n"
            "  crawler serve                           run until SIGTERM, then stop in order\n"
            "  crawler crawl --seed https://a.example  the same, starting from a URL you name\n"
            "  crawler status                          health, readiness, and metrics, once\n"
            "  crawler ring --format compact           this node's view of the keyspace\n"
            "\n"
            "configuration is read from the environment; see the README for every variable.\n"
            "  CRAWLER_NODE_ID=node-a CRAWLER_REDIS_HOST=redis.internal crawler serve"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--version", action="version", version=f"crawler {__version__}")
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser(
        "check-config",
        help="Load configuration from the environment, validate it, and report the result.",
    )

    validate = subparsers.add_parser(
        "validate",
        help="Report the effective configuration and run every startup check.",
    )
    validate.add_argument(
        "--offline",
        action="store_true",
        help="Skip the checks that need Redis. For CI and container builds.",
    )
    validate.add_argument(
        "--show-config",
        action="store_true",
        help="Print every effective setting, with secrets withheld.",
    )

    serve = subparsers.add_parser(
        "serve",
        help="Run this node: crawl, publish heartbeats, observe the cluster, serve probes.",
    )
    serve.add_argument(
        "--skip-validation",
        action="store_true",
        help="Start without running startup checks. For recovering a node whose "
        "dependencies are known-broken.",
    )

    crawl = subparsers.add_parser(
        "crawl",
        help="Run this node, starting from the given seed URLs.",
    )
    crawl.add_argument(
        "--seed",
        action="append",
        default=[],
        metavar="URL",
        help="A URL to start from. Repeatable. Added to any in CRAWLER_SEED_URLS, "
        "and routed to its owning node exactly like a discovered link.",
    )
    crawl.add_argument(
        "--skip-validation",
        action="store_true",
        help="Start without running startup checks.",
    )

    subparsers.add_parser(
        "status",
        help="Report this node's health, readiness, and metrics, then exit.",
    )

    ring = subparsers.add_parser(
        "ring",
        help="Render this node's view of the hash ring.",
    )
    ring.add_argument(
        "--format",
        choices=("summary", "compact", "pretty"),
        default="summary",
        help="How much of the ring to draw. Defaults to summary.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the CLI and return a process exit code."""
    args = build_parser().parse_args(argv)
    match args.command:
        case "check-config":
            return _check_config()
        case "validate":
            return asyncio.run(_validate(offline=args.offline, show_config=args.show_config))
        case "serve":
            return asyncio.run(_serve(skip_validation=args.skip_validation))
        case "crawl":
            return asyncio.run(_serve(skip_validation=args.skip_validation, seeds=tuple(args.seed)))
        case "status":
            return asyncio.run(_status())
        case "ring":
            return asyncio.run(_ring(style=args.format))
        case _:  # pragma: no cover - argparse enforces a valid command
            return 2


def _check_config() -> int:
    """Bootstrap the application from the environment and report validity."""
    try:
        root = build_composition_root()
    except CrawlerError as exc:
        # Logging may not be configured yet; the stdlib last-resort handler
        # still delivers errors to stderr.
        _logger.error("configuration invalid: %s", exc.message)
        return EXIT_FAILED
    config = root.config
    _logger.info(
        "configuration ok",
        extra={
            "node_id": config.crawler.node_id,
            "redis_host": config.redis.host,
            "redis_port": config.redis.port,
            "log_level": config.logging.level,
            "log_format": str(config.logging.format),
        },
    )
    return EXIT_OK


async def _validate(*, offline: bool, show_config: bool) -> int:
    """Report the effective configuration and run every startup check."""
    root = _build()
    if root is None:
        return EXIT_FAILED

    async with root:
        diagnostics = ConfigurationDiagnostics(root.config).run()
        if show_config:
            _write("effective configuration")
            for line in diagnostics.configuration.lines():
                _write(f"  {line}")
            if diagnostics.configuration.redacted:
                _write(f"  ({len(diagnostics.configuration.redacted)} value(s) withheld)")
            _write("")

        _write("configuration diagnostics")
        for line in describe(diagnostics.report.checks):
            _write(f"  {line}")
        _write(f"  {diagnostics.report.summary()}")
        _write("")

        report = await StartupValidator(root).validate(offline=offline)
        _write("startup checks")
        for line in describe(report.checks):
            _write(f"  {line}")
        _write(f"  {report.summary()}")

        if not report.can_start:
            _write("")
            _write("this node must not start; fix the failures above")
            return EXIT_FAILED
        if not report.ok or diagnostics.findings:
            _write("")
            _write("this node can start; the findings above are worth reading")
    return EXIT_OK


async def _serve(*, skip_validation: bool, seeds: Sequence[str] = ()) -> int:
    """Run the node until a stop signal arrives, then stop it in order.

    What "run" means: crawl, publish heartbeats, observe the cluster, detect
    failures, rebuild the ring, accept forwarded envelopes, and answer probes.

    The startup order is deliberate and runs inward. Probes come up first, so
    an orchestrator can watch the node start rather than guess at it.
    Observation comes next, because a node must be in the ring before
    ownership can be resolved for anything — including its own seeds. Crawling
    comes last, once there is a cluster to resolve ownership against.

    Args:
        skip_validation: Start without running the startup checks.
        seeds: Extra starting URLs, from ``crawler crawl --seed``. Appended to
            the configured ones and admitted by the same call, so there is one
            way in rather than two.
    """
    root = _build(extra_seeds=seeds)
    if root is None:
        return EXIT_FAILED

    stopping = asyncio.Event()
    async with root:
        if not skip_validation:
            report = await StartupValidator(root).validate()
            if not report.can_start:
                for line in describe(report.failures):
                    _write(line)
                _logger.error(
                    "refusing to start", extra={"failures": [c.name for c in report.failures]}
                )
                return EXIT_FAILED

        await root.start_operational_endpoint()
        await root.start_cluster_observation()
        placed = await root.start_crawling()
        _install_stop_handlers(stopping)
        _logger.info(
            "node running",
            extra={
                "node_id": root.config.crawler.node_id,
                "seeds_configured": len(root.config.crawler.seed_urls),
                "seeds_placed": placed,
                "crawl_workers": root.crawl_loop.concurrency,
                "observability_enabled": root.config.observability.enabled,
                "peers": len(root.config.forwarding.peers),
            },
        )
        _write(
            f"crawling with {root.crawl_loop.concurrency} worker(s); "
            f"{placed} seed(s) placed on this node"
        )

        await stopping.wait()
        _logger.info("stop requested")
        report_out = await GracefulShutdown(root).shutdown()
        _write(report_out.summary())
        _write(_crawl_summary(root))
        return EXIT_OK if report_out.clean else EXIT_FAILED


def _crawl_summary(root: CompositionRoot) -> str:
    """Return what the crawl achieved, for the operator watching it stop."""
    loop = root.crawl_loop_if_built()
    if loop is None:  # pragma: no cover - serve always builds one
        return "this node did not crawl"
    progress = loop.progress()
    return (
        f"crawled {progress.pages_fetched} page(s), "
        f"{progress.pages_failed} failed, "
        f"{progress.links_accepted} new link(s) accepted, "
        f"{progress.links_forwarded} forwarded"
    )


async def _status() -> int:
    """Report health, readiness, and metrics once, then exit.

    The same numbers ``/health``, ``/ready``, and ``/metrics`` serve, read
    directly rather than over HTTP. That matters when the endpoint is the
    thing that is broken, and it means this command works on a node that is
    not serving at all.
    """
    root = _build()
    if root is None:
        return EXIT_FAILED

    async with root:
        health = await root.health_monitor.health()
        _write(f"health: {health.status.value}")
        for line in describe(health.checks):
            _write(f"  {line}")

        readiness = await root.health_monitor.readiness()
        _write("")
        _write(f"readiness: {readiness.summary()}")
        for line in describe(readiness.checks):
            _write(f"  {line}")

        metrics = await root.metrics_collector.collect()
        _write("")
        _write("metrics")
        for line in render_text(metrics):
            _write(f"  {line}")
        if metrics.errors:
            _write("")
            for error in metrics.errors:
                _write(f"  unavailable: {error}")
        return EXIT_OK if health.ok else EXIT_FAILED


async def _ring(*, style: str) -> int:
    """Render this node's view of the keyspace.

    Reads the ring as it currently stands, which on a node that has not yet
    observed its cluster is empty. That is worth seeing rather than being an
    error: an unexpectedly empty ring is itself the answer to why a node is
    forwarding nothing.
    """
    root = _build()
    if root is None:
        return EXIT_FAILED

    async with root:
        ring = root.hash_ring
        snapshot = RingSnapshot(
            nodes=tuple(ring.nodes()),
            virtual_nodes=tuple(ring.virtual_nodes()),
            virtual_nodes_per_node=ring.virtual_nodes_per_node,
        )
        visualizer = RingVisualizer(snapshot)
        renderers = {
            "summary": visualizer.summary,
            "compact": visualizer.compact,
            "pretty": visualizer.pretty,
        }
        _write(renderers[style]())
        return EXIT_OK


def _build(*, extra_seeds: Sequence[str] = ()) -> CompositionRoot | None:
    """Build the object graph, reporting a configuration failure legibly.

    Args:
        extra_seeds: Seeds given on the command line. Merged into the loaded
            configuration, so ``--seed`` and ``CRAWLER_SEED_URLS`` are the
            same setting reached two ways rather than two settings.
    """
    try:
        return build_composition_root(extra_seeds=extra_seeds)
    except CrawlerError as exc:
        _logger.error("configuration invalid: %s", exc.message)
        _write(f"configuration invalid: {exc.message}")
        return None


def _install_stop_handlers(stopping: asyncio.Event) -> None:
    """Arrange for a stop signal to set ``stopping``.

    The handler only *sets an event*; it runs no shutdown itself. A signal
    handler runs in a restricted context where awaiting is not available and
    re-entrancy is a real hazard, so the correct amount of work to do inside
    one is none.

    Signals that this platform does not have are skipped rather than raising.
    Windows has no ``SIGTERM`` delivery in the POSIX sense, and a crawler
    that refused to run there in order to be strict about signal handling
    would be strict about the wrong thing.
    """
    loop = asyncio.get_running_loop()
    for name in _STOP_SIGNALS:
        received = getattr(signal, name, None)
        if received is None:  # pragma: no cover - platform dependent
            continue
        with contextlib.suppress(NotImplementedError, RuntimeError):
            # add_signal_handler is unavailable on Windows' proactor loop;
            # suppressing leaves Ctrl-C to raise KeyboardInterrupt as usual,
            # which the context manager still unwinds cleanly.
            loop.add_signal_handler(received, stopping.set)


def _write(line: str) -> None:
    """Write one line to stdout.

    Wrapped so every command writes the same way and a test can capture it,
    and kept apart from logging: the log is JSON for a collector, and this is
    text for a person.
    """
    sys.stdout.write(f"{line}\n")
