"""Composition root.

Dependency injection in this project is plain constructor injection — no
container library, no service locator. All wiring decisions live here and
nowhere else: as adapter implementations arrive in later milestones, this is
the only module that will instantiate them and hand them to the application
services.
"""

from crawler.application.services import OwnershipService
from crawler.core.config import (
    ApplicationConfig,
    ConfigLoader,
    ConfigSource,
    EnvironmentConfigSource,
)
from crawler.core.logging import configure_logging
from crawler.infrastructure.hashing import ConsistentHashRing, HashRingOwnershipResolver


class CompositionRoot:
    """Holds the assembled object graph for one application instance.

    Objects are constructed eagerly so that wiring errors surface at startup
    rather than on first use.
    """

    def __init__(self, config: ApplicationConfig) -> None:
        self._config = config
        # One ring instance, shared by the resolver and the service: ownership
        # answers must reflect registrations made through the service.
        self._hash_ring = ConsistentHashRing(
            virtual_nodes_per_node=config.hash_ring.virtual_nodes_per_node
        )
        self._ownership_resolver = HashRingOwnershipResolver(self._hash_ring)
        self._ownership_service = OwnershipService(self._hash_ring, self._ownership_resolver)

    @property
    def config(self) -> ApplicationConfig:
        """The fully-resolved, validated application configuration."""
        return self._config

    @property
    def hash_ring(self) -> ConsistentHashRing:
        """The consistent-hash ring backing domain ownership."""
        return self._hash_ring

    @property
    def ownership_resolver(self) -> HashRingOwnershipResolver:
        """Resolver answering domain-ownership questions against the ring."""
        return self._ownership_resolver

    @property
    def ownership_service(self) -> OwnershipService:
        """Application service for membership and ownership operations."""
        return self._ownership_service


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
