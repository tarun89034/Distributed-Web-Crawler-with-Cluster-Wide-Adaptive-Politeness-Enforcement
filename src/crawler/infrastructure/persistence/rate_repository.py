"""Redis-backed per-domain rate state storage."""

from typing import final

from crawler.core.logging import get_logger
from crawler.core.models import RateState
from crawler.core.value_objects import DomainName
from crawler.infrastructure.persistence.connection import RedisConnectionProvider
from crawler.infrastructure.persistence.keys import domain_rate_key
from crawler.infrastructure.persistence.responses import as_text
from crawler.infrastructure.persistence.retry import RetryPolicy, run_with_retry
from crawler.infrastructure.persistence.serialization import decode_rate_state, encode_rate_state

_logger = get_logger(__name__)


@final
class RedisRateRepository:
    """Stores token-bucket state under ``domain_rate:{domain}``.

    Implements the :class:`~crawler.core.interfaces.RateRepository` port.

    Persistence only: refill arithmetic, token spending, and any decision
    about whether a request may proceed belong to the rate-limiting
    milestone. This class moves a :class:`RateState` to and from Redis and
    forms no opinion about its contents.

    Entries carry no TTL. A domain's bucket stays valid until it is next
    written; expiring it would silently hand back a full burst allowance and
    defeat the politeness guarantee.
    """

    __slots__ = ("_policy", "_provider")

    def __init__(self, provider: RedisConnectionProvider, policy: RetryPolicy) -> None:
        self._provider = provider
        self._policy = policy

    async def save(self, state: RateState) -> None:
        """Persist ``state``, replacing any previous state for its domain.

        Raises:
            PersistenceError: If the write fails or ``state`` cannot be
                encoded.
        """
        key = domain_rate_key(state.domain)
        payload = encode_rate_state(state)

        async def call() -> None:
            await self._provider.client.set(key, payload)

        await run_with_retry(f"SET {key}", call, self._policy)
        _logger.debug(
            "rate state saved",
            extra={"domain": state.domain.value, "tokens": state.tokens},
        )

    async def load(self, domain: DomainName) -> RateState | None:
        """Return ``domain``'s stored rate state, or ``None`` if unset.

        Raises:
            PersistenceError: If the read fails or the stored payload is
                malformed.
        """
        key = domain_rate_key(domain)

        async def call() -> str | None:
            return as_text(await self._provider.client.get(key))

        raw = await run_with_retry(f"GET {key}", call, self._policy)
        if raw is None:
            return None
        return decode_rate_state(raw)

    async def delete(self, domain: DomainName) -> None:
        """Remove ``domain``'s rate state, whether or not it exists.

        Raises:
            PersistenceError: If the delete fails.
        """
        key = domain_rate_key(domain)

        async def call() -> None:
            await self._provider.client.delete(key)

        await run_with_retry(f"DEL {key}", call, self._policy)
        _logger.debug("rate state deleted", extra={"domain": domain.value})
