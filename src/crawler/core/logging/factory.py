"""Logging factory and structured formatter.

This module intentionally shares its name with the standard library's
``logging`` only at the package level (``crawler.core.logging``); absolute
imports keep the two unambiguous.
"""

import json
import logging
from datetime import UTC, datetime

from crawler.core.config import LogFormat, LoggingConfig

# Attributes present on every LogRecord; anything else was passed via
# ``extra=`` and belongs in the structured payload.
_RESERVED_ATTRS = frozenset(vars(logging.LogRecord("", 0, "", 0, "", (), None))) | frozenset(
    {"message", "asctime", "taskName"}
)

_TEXT_FORMAT = "%(asctime)s %(levelname)-8s %(name)s - %(message)s"


class JsonLogFormatter(logging.Formatter):
    """Formats log records as single-line JSON objects.

    Fields passed through ``extra=`` are merged into the payload, giving
    call sites structured logging with the standard library API.
    """

    def format(self, record: logging.LogRecord) -> str:
        """Render ``record`` as a JSON document."""
        payload: dict[str, object] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for key, value in record.__dict__.items():
            if key not in _RESERVED_ATTRS and not key.startswith("_"):
                payload[key] = value
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def configure_logging(config: LoggingConfig) -> None:
    """Configure the root logger according to ``config``.

    Called exactly once, from the composition root. Replaces any existing
    handlers so repeated bootstraps (tests) do not duplicate output.
    """
    formatter: logging.Formatter
    if config.format is LogFormat.JSON:
        formatter = JsonLogFormatter()
    else:
        formatter = logging.Formatter(_TEXT_FORMAT)
    handler = logging.StreamHandler()
    handler.setFormatter(formatter)
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(config.level)


def get_logger(name: str) -> logging.Logger:
    """Return the logger for ``name`` (conventionally ``__name__``)."""
    return logging.getLogger(name)
