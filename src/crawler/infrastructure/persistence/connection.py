"""Redis connection management.

One pool per process, owned by an object, created at the composition root.
There is no module-level client and no global state: two providers can
coexist (tests rely on it), and the pool's lifetime is exactly the
provider's.
"""

from typing import Self, final

from redis.asyncio import ConnectionPool, Redis
from redis.exceptions import RedisError

from crawler.core.config import RedisConfig
from crawler.core.logging import get_logger

_logger = get_logger(__name__)


@final
class RedisConnectionProvider:
    """Owns a Redis client and its connection pool.

    Construction performs no I/O — redis-py connects lazily on first command
    — so building the object graph never blocks on a store that may not be up
    yet. Call :meth:`health_check` when readiness actually matters.
    """

    __slots__ = ("_client", "_closed", "_owns_client")

    def __init__(self, client: Redis, *, owns_client: bool = True) -> None:
        """Wrap an existing ``client``.

        Args:
            client: The asyncio Redis client to use.
            owns_client: Whether :meth:`aclose` should close ``client``. Set
                ``False`` when the caller manages the client's lifetime, as
                tests sharing one server across cases do.
        """
        self._client = client
        self._owns_client = owns_client
        self._closed = False

    @classmethod
    def from_config(cls, config: RedisConfig) -> Self:
        """Build a provider with its own pool, sized and timed by ``config``."""
        pool = ConnectionPool(
            host=config.host,
            port=config.port,
            db=config.db,
            password=config.password,
            max_connections=config.max_connections,
            socket_connect_timeout=config.connection_timeout_seconds,
            socket_timeout=config.connection_timeout_seconds,
            # Payloads are JSON text; decoding here keeps `str` at the edge
            # rather than threading bytes through every repository.
            decode_responses=True,
        )
        _logger.info(
            "redis connection pool created",
            extra={
                "redis_host": config.host,
                "redis_port": config.port,
                "redis_db": config.db,
                "max_connections": config.max_connections,
            },
        )
        return cls(Redis(connection_pool=pool))

    @property
    def client(self) -> Redis:
        """The underlying client.

        Raises:
            RuntimeError: If the provider has already been closed. Reusing a
                closed provider is a wiring bug, not a storage failure, so it
                is not dressed up as a ``PersistenceError``.
        """
        if self._closed:
            raise RuntimeError("redis connection provider is closed")
        return self._client

    async def health_check(self) -> bool:
        """Return whether the server answers a ``PING``.

        Never raises: a health check reports status, and a probe endpoint
        that itself errors is worse than one that returns ``False``.
        """
        if self._closed:
            return False
        try:
            await self._client.ping()
        except (RedisError, OSError) as error:
            _logger.warning(
                "redis health check failed",
                extra={"error": type(error).__name__, "detail": str(error)},
            )
            return False
        return True

    async def aclose(self) -> None:
        """Close the client and release pooled connections.

        Idempotent, so shutdown paths may call it unconditionally.
        """
        if self._closed:
            return
        self._closed = True
        if self._owns_client:
            await self._client.aclose()
            _logger.info("redis connection pool closed")

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()
