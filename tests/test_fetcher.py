"""Tests for the HTTP fetching layer.

Every test runs against a real server on a real socket (see
``tests/http_support.py``). Nothing here mocks ``aiohttp``: redirect
following, decompression, and timeout handling live inside the client, and
mocking it would assert only that the fetcher made the calls the test author
imagined.
"""

import asyncio
import dataclasses
import json
from datetime import UTC, datetime

import pytest

from crawler.core.config import CrawlerConfig, HttpConfig
from crawler.core.domain import CrawlPriority
from crawler.core.exceptions import (
    CrawlerError,
    FetchTimeoutError,
    NetworkError,
    ResponseTooLargeError,
    TooManyRedirectsError,
)
from crawler.core.interfaces import Fetcher
from crawler.core.models import FetchContext, FetchResult, QueueEntry
from crawler.core.value_objects import URL
from crawler.infrastructure.http import AiohttpFetcher, HttpSessionProvider
from tests.http_support import COMPRESSED_BODY, OK_BODY

NOW = datetime(2026, 8, 4, 12, 0, 0, tzinfo=UTC)


def an_entry(url: str) -> FetchContext:
    """Return a fetch context for ``url``, as the scheduler would produce."""
    return FetchContext.for_entry(
        QueueEntry(
            url=URL(url),
            depth=1,
            discovered_at=NOW,
            priority=CrawlPriority.NORMAL,
        ),
        now=NOW,
    )


def replace_config(config: HttpConfig, **changes: object) -> HttpConfig:
    return dataclasses.replace(config, **changes)  # type: ignore[arg-type]


class TestPortConformance:
    async def test_fetcher_satisfies_the_port(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        port: Fetcher = fetcher
        result = await port.fetch(an_entry(f"{http_server}/ok"))
        assert isinstance(result, FetchResult)

    def test_repr_reports_settings(self, fetcher: AiohttpFetcher) -> None:
        assert "max_redirects=5" in repr(fetcher)


class TestSuccessfulFetch:
    async def test_two_hundred_returns_the_body(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        result = await fetcher.fetch(an_entry(f"{http_server}/ok"))
        assert result.status_code == 200
        assert result.body == OK_BODY
        assert result.is_success

    async def test_body_is_raw_bytes(self, fetcher: AiohttpFetcher, http_server: str) -> None:
        # Decoding is the parser's job; the fetcher must not guess a charset.
        result = await fetcher.fetch(an_entry(f"{http_server}/ok"))
        assert isinstance(result.body, bytes)

    async def test_result_records_both_urls(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        url = f"{http_server}/ok"
        result = await fetcher.fetch(an_entry(url))
        assert result.requested_url == URL(url)
        assert result.final_url == URL(url)
        assert result.redirect_count == 0
        assert not result.was_redirected

    async def test_result_records_content_metadata(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        result = await fetcher.fetch(an_entry(f"{http_server}/ok"))
        assert result.content_type is not None
        assert result.content_type.startswith("text/html")
        assert result.content_length == len(OK_BODY)

    async def test_result_records_timing(self, fetcher: AiohttpFetcher, http_server: str) -> None:
        result = await fetcher.fetch(an_entry(f"{http_server}/ok"))
        assert result.elapsed_seconds > 0
        assert result.fetched_at.tzinfo is not None

    async def test_headers_are_exposed_case_insensitively(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        result = await fetcher.fetch(an_entry(f"{http_server}/ok"))
        assert result.header("content-type") == result.header("Content-Type")
        assert result.header("CONTENT-TYPE") is not None

    async def test_result_is_immutable(self, fetcher: AiohttpFetcher, http_server: str) -> None:
        result = await fetcher.fetch(an_entry(f"{http_server}/ok"))
        with pytest.raises(dataclasses.FrozenInstanceError):
            result.status_code = 500  # type: ignore[misc]
        with pytest.raises(TypeError):
            result.headers["x"] = "y"  # type: ignore[index]

    async def test_an_absent_header_reads_as_none(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        result = await fetcher.fetch(an_entry(f"{http_server}/ok"))
        assert result.header("X-Never-Sent") is None

    async def test_fetch_url_matches_fetch(self, fetcher: AiohttpFetcher, http_server: str) -> None:
        url = URL(f"{http_server}/ok")
        assert (await fetcher.fetch_url(url)).body == (
            await fetcher.fetch(an_entry(url.value))
        ).body


class TestErrorStatuses:
    """Error statuses are answers, not failures: they must not raise."""

    @pytest.mark.parametrize(
        ("path", "status"),
        [("/notfound", 404), ("/toomany", 429), ("/error", 500)],
    )
    async def test_error_statuses_are_returned(
        self, fetcher: AiohttpFetcher, http_server: str, path: str, status: int
    ) -> None:
        result = await fetcher.fetch(an_entry(f"{http_server}{path}"))
        assert result.status_code == status

    async def test_four_oh_four_is_a_client_error(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        result = await fetcher.fetch(an_entry(f"{http_server}/notfound"))
        assert result.is_client_error
        assert not result.is_success

    async def test_five_hundred_is_a_server_error(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        result = await fetcher.fetch(an_entry(f"{http_server}/error"))
        assert result.is_server_error

    async def test_retry_after_header_is_preserved(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        # The politeness controller consumes this; the fetcher must not
        # interpret it, only carry it.
        result = await fetcher.fetch(an_entry(f"{http_server}/toomany"))
        assert result.status_code == 429
        assert result.header("Retry-After") == "120"

    async def test_error_bodies_are_still_returned(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        result = await fetcher.fetch(an_entry(f"{http_server}/error"))
        assert result.body == b"boom"


class TestRedirects:
    @pytest.mark.parametrize("path", ["/moved", "/found"])
    async def test_redirects_are_followed(
        self, fetcher: AiohttpFetcher, http_server: str, path: str
    ) -> None:
        result = await fetcher.fetch(an_entry(f"{http_server}{path}"))
        assert result.status_code == 200
        assert result.body == OK_BODY

    async def test_original_and_final_urls_are_both_recorded(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        requested = f"{http_server}/moved"
        result = await fetcher.fetch(an_entry(requested))
        assert result.requested_url == URL(requested)
        assert result.final_url == URL(f"{http_server}/ok")
        assert result.was_redirected

    async def test_redirect_count_is_recorded(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        result = await fetcher.fetch(an_entry(f"{http_server}/chain/2"))
        # /chain/2 -> /chain/1 -> /chain/0 -> /ok
        assert result.redirect_count == 3
        assert result.status_code == 200

    async def test_a_chain_at_exactly_the_limit_succeeds(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        # max_redirects is 5, and /chain/4 needs exactly five hops. The
        # configured number is the number actually followed.
        result = await fetcher.fetch(an_entry(f"{http_server}/chain/4"))
        assert result.redirect_count == 5
        assert result.status_code == 200

    async def test_one_hop_past_the_limit_raises(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        with pytest.raises(TooManyRedirectsError, match="redirects"):
            await fetcher.fetch(an_entry(f"{http_server}/chain/5"))

    async def test_a_redirect_loop_is_bounded(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        with pytest.raises(TooManyRedirectsError):
            await fetcher.fetch(an_entry(f"{http_server}/loop"))

    async def test_the_limit_is_configurable(
        self, http_config: HttpConfig, crawler_config: CrawlerConfig, http_server: str
    ) -> None:
        tight = replace_config(http_config, max_redirects=1)
        provider = HttpSessionProvider.from_config(tight, crawler_config)
        try:
            strict = AiohttpFetcher(provider, tight)
            # Exactly one redirect is allowed; two are not. /chain/1 needs
            # two hops: /chain/1 -> /chain/0 -> /ok.
            assert (await strict.fetch(an_entry(f"{http_server}/moved"))).status_code == 200
            with pytest.raises(TooManyRedirectsError):
                await strict.fetch(an_entry(f"{http_server}/chain/1"))
        finally:
            await provider.aclose()


class TestCompression:
    @pytest.mark.parametrize("path", ["/gzip", "/deflate"])
    async def test_compressed_bodies_are_decompressed(
        self, fetcher: AiohttpFetcher, http_server: str, path: str
    ) -> None:
        result = await fetcher.fetch(an_entry(f"{http_server}{path}"))
        assert result.body == COMPRESSED_BODY

    async def test_content_length_reflects_decompressed_size(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        # The Content-Length header describes the compressed transfer; the
        # model reports what is actually held in memory.
        result = await fetcher.fetch(an_entry(f"{http_server}/gzip"))
        assert result.content_length == len(COMPRESSED_BODY)
        assert result.content_length > int(result.header("Content-Length") or 0)


class TestHeaders:
    async def test_user_agent_is_sent(self, fetcher: AiohttpFetcher, http_server: str) -> None:
        result = await fetcher.fetch(an_entry(f"{http_server}/echo-headers"))
        sent = json.loads(result.body)
        assert sent["user-agent"] == "DistributedCrawler/1.0"

    async def test_standard_crawler_headers_are_sent(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        result = await fetcher.fetch(an_entry(f"{http_server}/echo-headers"))
        sent = json.loads(result.body)
        assert sent["accept"] == "text/html,*/*;q=0.8"
        assert sent["accept-language"] == "en"
        assert "gzip" in sent["accept-encoding"]

    async def test_the_user_agent_is_configurable(
        self, http_config: HttpConfig, crawler_config: CrawlerConfig, http_server: str
    ) -> None:
        renamed = dataclasses.replace(crawler_config, user_agent="CustomBot/9.9")
        provider = HttpSessionProvider.from_config(http_config, renamed)
        try:
            custom = AiohttpFetcher(provider, http_config)
            result = await custom.fetch(an_entry(f"{http_server}/echo-headers"))
            assert json.loads(result.body)["user-agent"] == "CustomBot/9.9"
        finally:
            await provider.aclose()

    async def test_extra_default_headers_are_sent(
        self, http_config: HttpConfig, crawler_config: CrawlerConfig, http_server: str
    ) -> None:
        provider = HttpSessionProvider.from_config(
            http_config, crawler_config, extra_headers={"X-Crawl-Session": "abc123"}
        )
        try:
            custom = AiohttpFetcher(provider, http_config)
            result = await custom.fetch(an_entry(f"{http_server}/echo-headers"))
            assert json.loads(result.body)["x-crawl-session"] == "abc123"
        finally:
            await provider.aclose()


class TestTimeouts:
    async def test_a_stalled_response_times_out(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        with pytest.raises(FetchTimeoutError, match="timed out"):
            await fetcher.fetch(an_entry(f"{http_server}/slow"))

    async def test_a_stalled_body_times_out(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        # Headers arrive promptly and the body then stalls, so only a read
        # or total budget can end this.
        with pytest.raises(FetchTimeoutError):
            await fetcher.fetch(an_entry(f"{http_server}/slow-body"))

    async def test_a_timeout_is_a_network_error(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        with pytest.raises(NetworkError):
            await fetcher.fetch(an_entry(f"{http_server}/slow"))

    async def test_the_total_budget_is_configurable(
        self, http_config: HttpConfig, crawler_config: CrawlerConfig, http_server: str
    ) -> None:
        # The total budget must stay >= the connect budget, so both drop.
        impatient = replace_config(
            http_config,
            connect_timeout_seconds=0.25,
            read_timeout_seconds=0.25,
            total_timeout_seconds=0.25,
        )
        provider = HttpSessionProvider.from_config(impatient, crawler_config)
        try:
            quick = AiohttpFetcher(provider, impatient)
            start = asyncio.get_running_loop().time()
            with pytest.raises(FetchTimeoutError):
                await quick.fetch(an_entry(f"{http_server}/slow"))
            assert asyncio.get_running_loop().time() - start < 3.0
        finally:
            await provider.aclose()


class TestConnectionFailures:
    async def test_an_unreachable_port_raises_a_network_error(
        self, fetcher: AiohttpFetcher
    ) -> None:
        # Port 1 on loopback: nothing listens there. Whether the OS refuses
        # immediately or the attempt hangs until the connect budget expires
        # is platform-dependent, so only the translated *category* is
        # asserted — both are NetworkError.
        with pytest.raises(NetworkError):
            await fetcher.fetch(an_entry("http://127.0.0.1:1/ok"))

    async def test_an_unresolvable_host_raises_a_network_error(
        self, fetcher: AiohttpFetcher
    ) -> None:
        with pytest.raises(NetworkError):
            await fetcher.fetch(an_entry("http://no-such-host.invalid/ok"))

    async def test_failures_stay_in_the_crawler_hierarchy(self, fetcher: AiohttpFetcher) -> None:
        with pytest.raises(CrawlerError):
            await fetcher.fetch(an_entry("http://127.0.0.1:1/ok"))

    async def test_aiohttp_exceptions_never_escape(self, fetcher: AiohttpFetcher) -> None:
        import aiohttp

        with pytest.raises(NetworkError) as caught:
            await fetcher.fetch(an_entry("http://127.0.0.1:1/ok"))
        assert not isinstance(caught.value, aiohttp.ClientError)
        # The original is chained, so the stack is still available.
        assert isinstance(caught.value.__cause__, aiohttp.ClientError)


class TestLargeResponses:
    async def test_a_large_body_within_the_cap_is_returned(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        size = 1_000_000
        result = await fetcher.fetch(an_entry(f"{http_server}/large?size={size}"))
        assert result.content_length == size
        assert len(result.body) == size

    async def test_a_body_over_the_cap_is_refused(
        self, http_config: HttpConfig, crawler_config: CrawlerConfig, http_server: str
    ) -> None:
        capped = replace_config(http_config, max_response_bytes=50_000)
        provider = HttpSessionProvider.from_config(capped, crawler_config)
        try:
            strict = AiohttpFetcher(provider, capped)
            with pytest.raises(ResponseTooLargeError, match="exceeds"):
                await strict.fetch(an_entry(f"{http_server}/large?size=500000"))
        finally:
            await provider.aclose()

    async def test_the_cap_is_a_network_error(
        self, http_config: HttpConfig, crawler_config: CrawlerConfig, http_server: str
    ) -> None:
        capped = replace_config(http_config, max_response_bytes=1_000)
        provider = HttpSessionProvider.from_config(capped, crawler_config)
        try:
            strict = AiohttpFetcher(provider, capped)
            with pytest.raises(NetworkError):
                await strict.fetch(an_entry(f"{http_server}/large?size=100000"))
        finally:
            await provider.aclose()


class TestCancellation:
    async def test_cancellation_propagates(self, fetcher: AiohttpFetcher, http_server: str) -> None:
        # CancelledError is a BaseException; it must pass straight through
        # rather than being logged as a fetch failure and swallowed.
        task = asyncio.create_task(fetcher.fetch(an_entry(f"{http_server}/slow")))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert task.cancelled()

    async def test_cancellation_is_not_reported_as_a_network_error(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        task = asyncio.create_task(fetcher.fetch(an_entry(f"{http_server}/slow")))
        await asyncio.sleep(0.05)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError as error:
            assert not isinstance(error, CrawlerError)
        else:  # pragma: no cover - the task must not complete
            pytest.fail("cancelled fetch completed")

    async def test_the_session_survives_a_cancelled_fetch(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        task = asyncio.create_task(fetcher.fetch(an_entry(f"{http_server}/slow")))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert (await fetcher.fetch(an_entry(f"{http_server}/ok"))).status_code == 200


class TestSessionLifecycle:
    async def test_the_session_is_reused_across_fetches(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        for _ in range(10):
            assert (await fetcher.fetch(an_entry(f"{http_server}/ok"))).status_code == 200

    async def test_connections_are_pooled(
        self, http_config: HttpConfig, crawler_config: CrawlerConfig, http_server: str
    ) -> None:
        # Repeated requests to one host must not open a connection each time.
        provider = HttpSessionProvider.from_config(http_config, crawler_config)
        try:
            pooled = AiohttpFetcher(provider, http_config)
            for _ in range(20):
                await pooled.fetch(an_entry(f"{http_server}/ok"))
            connector = provider.session.connector
            assert connector is not None
            total = sum(len(conns) for conns in connector._conns.values())
            assert total <= http_config.max_connections_per_host
        finally:
            await provider.aclose()

    async def test_concurrent_fetches_share_one_session(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        results = await asyncio.gather(
            *(fetcher.fetch(an_entry(f"{http_server}/ok")) for _ in range(30))
        )
        assert all(result.status_code == 200 for result in results)

    async def test_close_is_idempotent(
        self, http_config: HttpConfig, crawler_config: CrawlerConfig
    ) -> None:
        provider = HttpSessionProvider.from_config(http_config, crawler_config)
        await provider.aclose()
        await provider.aclose()
        assert provider.closed

    async def test_using_a_closed_provider_is_a_programming_error(
        self, http_config: HttpConfig, crawler_config: CrawlerConfig
    ) -> None:
        provider = HttpSessionProvider.from_config(http_config, crawler_config)
        await provider.aclose()
        with pytest.raises(RuntimeError, match="closed"):
            _ = provider.session

    async def test_context_manager_closes_the_session(
        self, http_config: HttpConfig, crawler_config: CrawlerConfig, http_server: str
    ) -> None:
        async with HttpSessionProvider.from_config(http_config, crawler_config) as provider:
            managed = AiohttpFetcher(provider, http_config)
            assert (await managed.fetch(an_entry(f"{http_server}/ok"))).status_code == 200
        assert provider.closed

    async def test_two_providers_are_independent(
        self, http_config: HttpConfig, crawler_config: CrawlerConfig, http_server: str
    ) -> None:
        first = HttpSessionProvider.from_config(http_config, crawler_config)
        second = HttpSessionProvider.from_config(http_config, crawler_config)
        try:
            await first.aclose()
            other = AiohttpFetcher(second, http_config)
            assert (await other.fetch(an_entry(f"{http_server}/ok"))).status_code == 200
        finally:
            await second.aclose()
