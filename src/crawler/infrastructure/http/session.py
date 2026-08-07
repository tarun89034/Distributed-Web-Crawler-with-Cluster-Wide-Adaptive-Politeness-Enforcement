"""HTTP session and connection management.

One :class:`aiohttp.ClientSession` per process, owned by an object and
created at the composition root. There is no module-level session and no
global state: two providers can coexist, which the tests rely on, and the
session's lifetime is exactly the provider's.
"""

from collections.abc import Mapping
from typing import Self, final

import aiohttp

from crawler.core.config import CrawlerConfig, HttpConfig
from crawler.core.logging import get_logger
from crawler.infrastructure.http.address_guard import AddressGuard, build_resolver

_logger = get_logger(__name__)

#: Sent on every request. aiohttp decompresses matching responses
#: transparently, so the fetcher never sees encoded bytes.
ACCEPT_ENCODING = "gzip, deflate"


def build_default_headers(
    http: HttpConfig,
    user_agent: str,
    extra: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Return the headers sent with every request.

    A crawler that does not identify itself is indistinguishable from an
    attacker, so the User-Agent is mandatory rather than optional. ``extra``
    is applied last and may override any default.
    """
    headers = {
        "User-Agent": user_agent,
        "Accept": http.accept,
        "Accept-Language": http.accept_language,
        "Accept-Encoding": ACCEPT_ENCODING,
    }
    if extra:
        headers.update(extra)
    return headers


@final
class HttpSessionProvider:
    """Owns the client session and its connection pool.

    Connection pooling is the difference between one TCP handshake per host
    and one per request — and, on HTTPS, one TLS negotiation per host rather
    than per request. For a crawler making many requests to the same host in
    sequence, that is most of the cost of a fetch.

    Construction performs no I/O; the session connects lazily on first
    request, so building the object graph never blocks on the network.
    """

    __slots__ = ("_closed", "_owns_session", "_session")

    def __init__(self, session: aiohttp.ClientSession, *, owns_session: bool = True) -> None:
        """Wrap an existing ``session``.

        Args:
            session: The client session to use.
            owns_session: Whether :meth:`aclose` should close ``session``.
                Set ``False`` when the caller manages its lifetime.
        """
        self._session = session
        self._owns_session = owns_session
        self._closed = False

    @classmethod
    def from_config(
        cls,
        http: HttpConfig,
        crawler: CrawlerConfig,
        *,
        extra_headers: Mapping[str, str] | None = None,
    ) -> Self:
        """Build a provider with its own pool, sized and timed by config."""
        # Idle connections are kept alive between requests by default, which
        # is the whole point of the pool for a crawler that revisits hosts.
        #
        # The resolver is where the SSRF guard lives, and it lives there
        # rather than in the fetcher for one reason: the connector resolves
        # *every* hop, so a redirect onto a private address is checked without
        # anything above having to know redirects happen. `None` is aiohttp's
        # own default, which is what an opted-out node gets.
        guard = AddressGuard(allow_private=http.allow_private_addresses)
        connector = aiohttp.TCPConnector(
            limit=http.max_connections,
            limit_per_host=http.max_connections_per_host,
            resolver=build_resolver(guard),
        )
        timeout = aiohttp.ClientTimeout(
            total=http.total_timeout_seconds,
            connect=http.connect_timeout_seconds,
            sock_read=http.read_timeout_seconds,
        )
        session = aiohttp.ClientSession(
            connector=connector,
            timeout=timeout,
            headers=build_default_headers(http, crawler.user_agent, extra_headers),
            # Statuses are data, not exceptions: a 404 is an answer the
            # crawler records, so aiohttp must not raise on it.
            raise_for_status=False,
            auto_decompress=True,
        )
        _logger.info(
            "http session created",
            extra={
                "user_agent": crawler.user_agent,
                "max_connections": http.max_connections,
                "max_connections_per_host": http.max_connections_per_host,
                "total_timeout_seconds": http.total_timeout_seconds,
                "address_guard": "enabled" if guard.enabled else "disabled",
            },
        )
        return cls(session)

    @property
    def session(self) -> aiohttp.ClientSession:
        """The underlying client session.

        Raises:
            RuntimeError: If the provider has already been closed. Reusing a
                closed provider is a wiring bug, not a network failure, so it
                is not dressed up as a ``NetworkError``.
        """
        if self._closed:
            raise RuntimeError("http session provider is closed")
        return self._session

    @property
    def closed(self) -> bool:
        """Whether the provider has been closed."""
        return self._closed

    async def aclose(self) -> None:
        """Close the session and release pooled connections.

        Idempotent, so shutdown paths may call it unconditionally.
        """
        if self._closed:
            return
        self._closed = True
        if self._owns_session:
            await self._session.close()
            _logger.info("http session closed")

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()
