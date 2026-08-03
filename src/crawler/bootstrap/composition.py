"""Composition root.

Dependency injection in this project is plain constructor injection — no
container library, no service locator. All wiring decisions live here and
nowhere else: as adapter implementations arrive in later milestones, this is
the only module that will instantiate them and hand them to the application
services.
"""

from crawler.core.config import (
    ApplicationConfig,
    ConfigLoader,
    ConfigSource,
    EnvironmentConfigSource,
)
from crawler.core.logging import configure_logging


class CompositionRoot:
    """Holds the assembled object graph for one application instance.

    In the foundation milestone the graph is just the validated
    configuration; factory methods for services will be added alongside
    their adapters.
    """

    def __init__(self, config: ApplicationConfig) -> None:
        self._config = config

    @property
    def config(self) -> ApplicationConfig:
        """The fully-resolved, validated application configuration."""
        return self._config


def build_composition_root(source: ConfigSource | None = None) -> CompositionRoot:
    """Bootstrap the application: load configuration and configure logging.

    Args:
        source: Raw configuration source; defaults to process environment
            variables. Tests inject a ``MappingConfigSource`` here.

    Returns:
        A ready :class:`CompositionRoot`.

    Raises:
        ConfigurationError: If configuration is missing or invalid.
    """
    loader = ConfigLoader(source if source is not None else EnvironmentConfigSource())
    config = loader.load()
    configure_logging(config.logging)
    return CompositionRoot(config)
