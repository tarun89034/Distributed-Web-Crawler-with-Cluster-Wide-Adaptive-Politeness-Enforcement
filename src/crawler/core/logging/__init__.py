"""Centralised structured logging.

All modules obtain loggers through :func:`get_logger`; the root logger is
configured exactly once, at the composition root, via
:func:`configure_logging`. No module calls ``print``.
"""

from crawler.core.logging.factory import JsonLogFormatter, configure_logging, get_logger

__all__ = [
    "JsonLogFormatter",
    "configure_logging",
    "get_logger",
]
