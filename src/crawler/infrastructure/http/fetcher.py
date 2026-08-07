"""Asynchronous HTTP fetcher.

Implements the :class:`~crawler.core.interfaces.Fetcher` port. Downloads a
URL and returns the bytes; it does not interpret them. See
``docs/Architecture.md`` for why that boundary is drawn where it is.
"""

import time
from typing import Final, final

import aiohttp

from crawler.core.clock import Clock, system_clock
from crawler.core.config import HttpConfig
from crawler.core.events import FetchCompleted, FetchFailed, FetchStarted
from crawler.core.exceptions import (
    FetchTimeoutError,
    NetworkError,
    ResponseTooLargeError,
    TooManyRedirectsError,
)
from crawler.core.logging import get_logger
from crawler.core.models import FetchContext, FetchResult
from crawler.core.value_objects import URL
from crawler.infrastructure.http.address_guard import AddressGuard
from crawler.infrastructure.http.session import HttpSessionProvider

_logger = get_logger(__name__)

#: Body is streamed in chunks of this size so an oversized response is
#: abandoned early rather than buffered to completion first.
_CHUNK_BYTES: Final = 64 * 1024


@final
class AiohttpFetcher:
    """Downloads URLs over HTTP and returns raw responses.

    Every status the server produces — ``200``, ``404``, ``429``, ``500`` —
    comes back as a :class:`FetchResult`. Those are answers, and a crawler
    needs to record them. Only the *absence* of a response raises: a refused
    connection, a timeout, a redirect loop, an oversized body.

    All ``aiohttp`` exceptions are translated at this boundary. Nothing above
    infrastructure ever sees an ``aiohttp`` type, which is what keeps the
    ``Fetcher`` port genuinely swappable.

    :class:`asyncio.CancelledError` is never caught. It inherits from
    ``BaseException`` rather than ``Exception``, and the ``except`` clauses
    here name concrete client errors, so a cancelled fetch unwinds
    immediately instead of being logged as a failure and swallowed.
    """

    __slots__ = ("_clock", "_config", "_guard", "_provider")

    def __init__(
        self,
        provider: HttpSessionProvider,
        config: HttpConfig,
        *,
        clock: Clock | None = None,
    ) -> None:
        """Initialise the fetcher.

        Args:
            provider: Owner of the shared client session.
            config: Timeouts, redirect limit, and body cap.
            clock: Source of the completion timestamp. Latency is measured
                with a monotonic counter instead, so a clock adjustment
                mid-request cannot produce a negative duration.
        """
        self._provider = provider
        self._config = config
        self._clock = clock if clock is not None else system_clock
        # Covers the hosts the resolver never sees. aiohttp short-circuits
        # resolution for a host that is already a literal address, so
        # `GuardedResolver` alone would leave `http://127.0.0.1/` — and a
        # redirect onto one — unchecked. Neither half is sufficient alone.
        self._guard = AddressGuard(allow_private=config.allow_private_addresses)

    async def fetch(self, context: FetchContext) -> FetchResult:
        """Fetch the URL described by ``context``.

        Raises:
            FetchTimeoutError: If the connect, read, or total budget expires.
            TooManyRedirectsError: If the redirect limit is exceeded.
            ResponseTooLargeError: If the body exceeds the configured cap.
            NetworkError: If the request fails for any other reason.
        """
        return await self._fetch(context.url, context)

    async def fetch_url(self, url: URL) -> FetchResult:
        """Fetch ``url`` directly, without a request context.

        The same operation as :meth:`fetch`, for callers holding only a URL.
        Log records simply carry no request identity.

        Raises:
            FetchTimeoutError: If the connect, read, or total budget expires.
            TooManyRedirectsError: If the redirect limit is exceeded.
            ResponseTooLargeError: If the body exceeds the configured cap.
            NetworkError: If the request fails for any other reason.
        """
        return await self._fetch(url, None)

    async def _fetch(self, url: URL, context: FetchContext | None) -> FetchResult:
        """Perform the request, attributing log records to ``context``."""
        identity = self._identity(context)
        started = FetchStarted(url=url, domain=url.domain)
        _logger.debug(
            "fetch started",
            extra={
                "event": type(started).__name__,
                "url": url.value,
                "domain": url.domain.value,
                **identity,
            },
        )
        # Monotonic, so latency stays correct across a wall-clock adjustment.
        start = time.perf_counter()
        try:
            return await self._perform(url, start, identity)
        except TimeoutError as error:
            # aiohttp raises the builtin TimeoutError; CancelledError is a
            # BaseException and so passes straight through this clause.
            timed_out = FetchTimeoutError(f"fetch of {url.value} timed out")
            raise self._log_failure(url, start, timed_out, error, identity) from error
        except aiohttp.TooManyRedirects as error:
            looping = TooManyRedirectsError(
                f"fetch of {url.value} exceeded {self._config.max_redirects} redirects"
            )
            raise self._log_failure(url, start, looping, error, identity) from error
        except ResponseTooLargeError as error:
            raise self._log_failure(url, start, error, error, identity) from error
        except aiohttp.ClientError as error:
            failed = NetworkError(f"fetch of {url.value} failed: {type(error).__name__}: {error}")
            raise self._log_failure(url, start, failed, error, identity) from error

    @staticmethod
    def _identity(context: FetchContext | None) -> dict[str, object]:
        """Return the log fields identifying this request, if any."""
        if context is None:
            return {}
        return {
            "request_id": str(context.request_id),
            "attempt": context.attempt_number,
        }

    async def _perform(self, url: URL, start: float, identity: dict[str, object]) -> FetchResult:
        """Issue the request and assemble the result."""
        self._guard.check_url(url)
        session = self._provider.session
        async with session.get(
            url.value,
            allow_redirects=self._config.max_redirects > 0,
            # aiohttp raises once the redirect count *reaches* its limit, so
            # its argument is one more than the number it will follow. Adding
            # one here makes the configured value mean what it says: with
            # max_redirects=3, a three-hop chain succeeds and a four-hop
            # chain fails.
            max_redirects=self._config.max_redirects + 1,
        ) as response:
            # Every hop, not only the last: aiohttp has already connected to
            # each one, and a chain that passed through a private address is
            # a chain that reached it. Checked before the body is read, so a
            # refusal costs headers rather than a download.
            for hop in (*response.history, response):
                self._guard.check_literal(hop.url.host or "")
            body = await self._read_body(response, url)
            elapsed = time.perf_counter() - start
            result = FetchResult(
                requested_url=url,
                final_url=URL(str(response.url)),
                status_code=response.status,
                headers=dict(response.headers),
                body=body,
                content_type=response.headers.get("Content-Type"),
                content_length=len(body),
                elapsed_seconds=elapsed,
                fetched_at=self._clock(),
                redirect_count=len(response.history),
            )

        completed = FetchCompleted(
            url=url,
            final_url=result.final_url,
            status_code=result.status_code,
            elapsed_seconds=result.elapsed_seconds,
            content_length=result.content_length,
            redirect_count=result.redirect_count,
        )
        _logger.info(
            "fetch completed",
            extra={
                "event": type(completed).__name__,
                "event_id": str(completed.event_id),
                "url": url.value,
                "final_url": result.final_url.value,
                "status": result.status_code,
                "latency_ms": round(result.elapsed_seconds * 1000, 2),
                "bytes": result.content_length,
                "redirects": result.redirect_count,
                **identity,
            },
        )
        return result

    async def _read_body(self, response: aiohttp.ClientResponse, url: URL) -> bytes:
        """Stream the body, refusing anything over the configured cap.

        Streaming rather than ``response.read()`` is what makes the cap
        meaningful: an oversized body is abandoned as soon as it crosses the
        limit, instead of being fully buffered and then rejected.

        Sizes are measured *after* decompression, since that is what occupies
        memory — a small gzip stream can expand enormously.
        """
        limit = self._config.max_response_bytes
        chunks: list[bytes] = []
        total = 0
        async for chunk in response.content.iter_chunked(_CHUNK_BYTES):
            total += len(chunk)
            if total > limit:
                raise ResponseTooLargeError(f"response from {url.value} exceeds {limit} bytes")
            chunks.append(chunk)
        return b"".join(chunks)

    def _log_failure(
        self,
        url: URL,
        start: float,
        translated: NetworkError,
        cause: BaseException,
        identity: dict[str, object],
    ) -> NetworkError:
        """Record the failure and return the error for the caller to raise."""
        elapsed = time.perf_counter() - start
        event = FetchFailed(url=url, reason=translated.message, elapsed_seconds=elapsed)
        _logger.warning(
            "fetch failed",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "url": url.value,
                "reason": translated.message,
                "error": type(cause).__name__,
                "latency_ms": round(elapsed * 1000, 2),
                **identity,
            },
        )
        return translated

    def __repr__(self) -> str:
        return (
            f"AiohttpFetcher(max_redirects={self._config.max_redirects}, "
            f"total_timeout={self._config.total_timeout_seconds})"
        )
