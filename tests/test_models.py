"""Tests for domain model construction, immutability, and value equality."""

import dataclasses
from datetime import UTC, datetime

import pytest

from crawler.core.domain import CrawlPriority, NodeStatus
from crawler.core.events import DomainEvent, URLDiscovered
from crawler.core.models import (
    FetchResult,
    Heartbeat,
    NodeInfo,
    Ownership,
    QueueEntry,
    RateState,
)
from crawler.core.value_objects import URL, DomainName, NodeID

NOW = datetime(2026, 8, 3, 12, 0, 0, tzinfo=UTC)


class TestModelConstruction:
    def test_heartbeat(self) -> None:
        beat = Heartbeat(node_id=NodeID("node-1"), sequence=7, sent_at=NOW)
        assert beat.sequence == 7

    def test_node_info(self) -> None:
        node = NodeInfo(
            node_id=NodeID("node-1"),
            host="10.0.0.5",
            port=8080,
            status=NodeStatus.ACTIVE,
            joined_at=NOW,
        )
        assert node.status is NodeStatus.ACTIVE

    def test_ownership(self) -> None:
        record = Ownership(
            domain=DomainName("example.com"), owner=NodeID("node-1"), acquired_at=NOW
        )
        assert record.owner == NodeID("node-1")

    def test_queue_entry_defaults(self) -> None:
        entry = QueueEntry(url=URL("https://example.com/"), depth=0, discovered_at=NOW)
        assert entry.priority is CrawlPriority.NORMAL
        assert entry.parent is None

    def test_rate_state(self) -> None:
        state = RateState(domain=DomainName("example.com"), tokens=4.5, last_refill_at=NOW)
        assert state.tokens == 4.5

    def test_fetch_result(self) -> None:
        result = FetchResult(
            requested_url=URL("https://example.com/"),
            final_url=URL("https://example.com/"),
            status_code=200,
            headers={"Content-Type": "text/html"},
            body=b"<html></html>",
            content_type="text/html",
            content_length=13,
            elapsed_seconds=0.05,
            fetched_at=NOW,
        )
        assert result.status_code == 200
        assert result.is_success
        assert not result.was_redirected
        # Header names are case-insensitive; lookups must not care.
        assert result.header("content-type") == "text/html"


class TestModelSemantics:
    def test_models_are_frozen(self) -> None:
        beat = Heartbeat(node_id=NodeID("node-1"), sequence=1, sent_at=NOW)
        with pytest.raises(dataclasses.FrozenInstanceError):
            beat.sequence = 2  # type: ignore[misc]

    def test_models_compare_by_value(self) -> None:
        a = Heartbeat(node_id=NodeID("node-1"), sequence=1, sent_at=NOW)
        b = Heartbeat(node_id=NodeID("node-1"), sequence=1, sent_at=NOW)
        assert a == b

    def test_events_are_immutable_domain_events(self) -> None:
        event = URLDiscovered(url=URL("https://example.com/"), depth=1)
        assert isinstance(event, DomainEvent)
        assert event.occurred_at.tzinfo is not None
        with pytest.raises(dataclasses.FrozenInstanceError):
            event.depth = 2  # type: ignore[misc]
