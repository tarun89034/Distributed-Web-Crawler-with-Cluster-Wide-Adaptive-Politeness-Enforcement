"""CLI entry point.

Exposed as the ``crawler`` console script. The only command in this
milestone is ``check-config``, which exercises the full configuration and
logging bootstrap without starting any crawl behaviour.
"""

import argparse
from collections.abc import Sequence

from crawler import __version__
from crawler.bootstrap import build_composition_root
from crawler.core.exceptions import CrawlerError
from crawler.core.logging import get_logger


def build_parser() -> argparse.ArgumentParser:
    """Return the top-level argument parser for the ``crawler`` command."""
    parser = argparse.ArgumentParser(
        prog="crawler",
        description="Distributed web crawler node control.",
    )
    parser.add_argument("--version", action="version", version=f"crawler {__version__}")
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser(
        "check-config",
        help="Load configuration from the environment, validate it, and report the result.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the CLI and return a process exit code."""
    args = build_parser().parse_args(argv)
    if args.command == "check-config":
        return _check_config()
    return 2  # Defensive: argparse enforces a valid command.


def _check_config() -> int:
    """Bootstrap the application from the environment and report validity."""
    logger = get_logger(__name__)
    try:
        root = build_composition_root()
    except CrawlerError as exc:
        # Logging may not be configured yet; the stdlib last-resort handler
        # still delivers errors to stderr.
        logger.error("configuration invalid: %s", exc.message)
        return 1
    config = root.config
    logger.info(
        "configuration ok",
        extra={
            "node_id": config.crawler.node_id,
            "redis_host": config.redis.host,
            "redis_port": config.redis.port,
            "log_level": config.logging.level,
            "log_format": str(config.logging.format),
        },
    )
    return 0
