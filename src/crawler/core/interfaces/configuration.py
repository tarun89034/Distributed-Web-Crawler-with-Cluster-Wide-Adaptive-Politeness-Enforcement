"""Configuration port."""

from typing import Protocol

from crawler.core.config import ApplicationConfig


class ConfigurationProvider(Protocol):
    """Supplies the fully-resolved application configuration.

    :class:`crawler.core.config.ConfigLoader` satisfies this protocol
    structurally; alternative providers (files, secret stores) can be added
    without touching consumers.
    """

    def load(self) -> ApplicationConfig:
        """Return a validated :class:`ApplicationConfig`.

        Raises:
            ConfigurationError: If any value is missing, malformed, or
                inconsistent.
        """
        ...
