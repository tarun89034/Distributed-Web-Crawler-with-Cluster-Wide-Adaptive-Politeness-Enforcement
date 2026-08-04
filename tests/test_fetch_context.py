"""Tests for the fetch context abstraction."""

import dataclasses
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest

from crawler.core.domain import CrawlPriority
from crawler.core.exceptions import ValidationError
from crawler.core.interfaces import Fetcher
from crawler.core.models import FetchContext, QueueEntry
from crawler.core.value_objects import URL, DomainName
from crawler.infrastructure.http import AiohttpFetcher

NOW = datetime(2026, 8, 4, 12, 0, 0, tzinfo=UTC)


def an_entry(url: str = "https://example.com/a") -> QueueEntry:
    return QueueEntry(
        url=URL(url),
        depth=2,
        discovered_at=NOW,
        priority=CrawlPriority.HIGH,
        parent=URL("https://example.com/"),
    )


class TestConstruction:
    def test_carries_the_queue_entry(self) -> None:
        entry = an_entry()
        context = FetchContext.for_entry(entry, now=NOW)
        assert context.entry is entry

    def test_for_entry_shares_one_instant(self) -> None:
        # A first attempt dispatched as soon as it is chosen.
        context = FetchContext.for_entry(an_entry(), now=NOW)
        assert context.scheduled_at == NOW
        assert context.dispatch_started_at == NOW

    def test_timestamps_can_differ(self) -> None:
        # A later attempt keeps the original scheduling time and moves only
        # the dispatch time, so both ages remain recoverable.
        later = NOW + timedelta(seconds=30)
        context = FetchContext(
            entry=an_entry(),
            scheduled_at=NOW,
            dispatch_started_at=later,
            attempt_number=2,
        )
        assert context.scheduled_at == NOW
        assert context.dispatch_started_at == later

    def test_attempt_number_defaults_to_one(self) -> None:
        assert FetchContext.for_entry(an_entry(), now=NOW).attempt_number == 1

    def test_attempt_number_can_be_set(self) -> None:
        context = FetchContext.for_entry(an_entry(), now=NOW, attempt_number=3)
        assert context.attempt_number == 3

    @pytest.mark.parametrize("attempt", [0, -1])
    def test_a_non_positive_attempt_is_rejected(self, attempt: int) -> None:
        with pytest.raises(ValidationError, match="attempt_number"):
            FetchContext.for_entry(an_entry(), now=NOW, attempt_number=attempt)


class TestRequestId:
    def test_is_generated_automatically(self) -> None:
        assert isinstance(FetchContext.for_entry(an_entry(), now=NOW).request_id, UUID)

    def test_is_unique_per_context(self) -> None:
        first = FetchContext.for_entry(an_entry(), now=NOW)
        second = FetchContext.for_entry(an_entry(), now=NOW)
        assert first.request_id != second.request_id

    def test_identifies_the_attempt_not_the_url(self) -> None:
        # Two attempts at the same URL are distinct requests.
        entry = an_entry()
        first = FetchContext.for_entry(entry, now=NOW)
        second = FetchContext.for_entry(entry, now=NOW, attempt_number=2)
        assert first.request_id != second.request_id

    def test_can_be_supplied(self) -> None:
        fixed = UUID("12345678-1234-5678-1234-567812345678")
        context = FetchContext(
            entry=an_entry(), scheduled_at=NOW, dispatch_started_at=NOW, request_id=fixed
        )
        assert context.request_id == fixed


class TestDerivedAccess:
    def test_exposes_the_url(self) -> None:
        context = FetchContext.for_entry(an_entry("https://news.example/x"), now=NOW)
        assert context.url == URL("https://news.example/x")

    def test_exposes_the_domain(self) -> None:
        context = FetchContext.for_entry(an_entry("https://news.example/x"), now=NOW)
        assert context.domain == DomainName("news.example")

    def test_first_attempt_is_not_a_retry(self) -> None:
        assert FetchContext.for_entry(an_entry(), now=NOW).is_retry is False

    def test_a_later_attempt_is_a_retry(self) -> None:
        assert FetchContext.for_entry(an_entry(), now=NOW, attempt_number=2).is_retry is True

    def test_entry_details_survive_intact(self) -> None:
        # The context adds circumstances; it must not lose the work item.
        context = FetchContext.for_entry(an_entry(), now=NOW)
        assert context.entry.depth == 2
        assert context.entry.priority is CrawlPriority.HIGH
        assert context.entry.parent == URL("https://example.com/")


class TestImmutability:
    def test_is_frozen(self) -> None:
        context = FetchContext.for_entry(an_entry(), now=NOW)
        with pytest.raises(dataclasses.FrozenInstanceError):
            context.attempt_number = 5  # type: ignore[misc]
        with pytest.raises(dataclasses.FrozenInstanceError):
            context.entry = an_entry("https://other.example/")  # type: ignore[misc]

    def test_derived_properties_cannot_be_assigned(self) -> None:
        context = FetchContext.for_entry(an_entry(), now=NOW)
        with pytest.raises((TypeError, AttributeError)):
            context.url = URL("https://other.example/")  # type: ignore[misc]

    def test_compares_by_value(self) -> None:
        entry = an_entry()
        fixed = UUID("12345678-1234-5678-1234-567812345678")
        first = FetchContext(
            entry=entry, scheduled_at=NOW, dispatch_started_at=NOW, request_id=fixed
        )
        second = FetchContext(
            entry=entry, scheduled_at=NOW, dispatch_started_at=NOW, request_id=fixed
        )
        assert first == second


class TestFetcherIntegration:
    async def test_the_fetcher_accepts_a_context(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        context = FetchContext.for_entry(an_entry(f"{http_server}/ok"), now=NOW)
        result = await fetcher.fetch(context)
        assert result.status_code == 200
        assert result.requested_url == context.url

    async def test_the_port_accepts_a_context(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        # Structural conformance to the revised Fetcher signature.
        port: Fetcher = fetcher
        context = FetchContext.for_entry(an_entry(f"{http_server}/ok"), now=NOW)
        assert (await port.fetch(context)).status_code == 200

    async def test_context_and_url_paths_agree(
        self, fetcher: AiohttpFetcher, http_server: str
    ) -> None:
        # fetch(context) and fetch_url(url) are the same operation; only the
        # log attribution differs.
        url = URL(f"{http_server}/ok")
        by_context = await fetcher.fetch(FetchContext.for_entry(an_entry(url.value), now=NOW))
        by_url = await fetcher.fetch_url(url)
        assert by_context.status_code == by_url.status_code
        assert by_context.body == by_url.body
