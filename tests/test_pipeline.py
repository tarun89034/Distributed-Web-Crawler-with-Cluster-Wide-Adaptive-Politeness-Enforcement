"""Tests for the URL execution pipeline: routing, scheduling, dispatch.

Covers the path a discovered URL takes — normalise, resolve owner, then
either enqueue locally or package a forwarding envelope — and the scheduler
that drains the local frontier.
"""

import dataclasses
from datetime import UTC, datetime

import pytest

from crawler.application.services import RoutingService, SchedulerService
from crawler.core.config import FrontierConfig
from crawler.core.domain import CrawlPriority
from crawler.core.exceptions import FrontierFullError, HashRingError
from crawler.core.models import ForwardingEnvelope, QueueEntry
from crawler.core.value_objects import URL, EnvelopeID, NodeID
from crawler.infrastructure.hashing import ConsistentHashRing, HashRingOwnershipResolver
from crawler.infrastructure.scheduling import LocalFrontier

NOW = datetime(2026, 8, 4, 12, 0, 0, tzinfo=UTC)
LOCAL = NodeID("node-00")
REMOTE = NodeID("node-01")


def a_frontier(*, max_size: int = 1_000, aging_interval: int = 100) -> LocalFrontier:
    return LocalFrontier(FrontierConfig(max_size=max_size, aging_interval_cycles=aging_interval))


def a_ring() -> ConsistentHashRing:
    ring = ConsistentHashRing()
    ring.add_node(LOCAL)
    ring.add_node(REMOTE)
    return ring


def find_domain_owned_by(ring: ConsistentHashRing, node_id: NodeID) -> str:
    """Return a hostname the ring assigns to ``node_id``."""
    from crawler.core.value_objects import DomainName

    for index in range(10_000):
        candidate = f"site{index:05d}.example"
        if ring.get_owner(DomainName(candidate)) == node_id:
            return candidate
    raise AssertionError(f"no domain found for {node_id.value}")


def build_pipeline(
    *, max_size: int = 1_000
) -> tuple[RoutingService, SchedulerService, ConsistentHashRing]:
    ring = a_ring()
    scheduler = SchedulerService(a_frontier(max_size=max_size))
    router = RoutingService(HashRingOwnershipResolver(ring), scheduler, LOCAL, clock=lambda: NOW)
    return router, scheduler, ring


def an_entry(name: str, priority: CrawlPriority = CrawlPriority.NORMAL) -> QueueEntry:
    return QueueEntry(
        url=URL(f"https://example.com/{name}"),
        depth=0,
        discovered_at=NOW,
        priority=priority,
    )


class TestSchedulerService:
    async def test_submitted_entry_is_dispatched(self) -> None:
        scheduler = SchedulerService(a_frontier())
        entry = an_entry("a")
        await scheduler.submit(entry)
        assert await scheduler.pending() == 1
        assert await scheduler.dispatch_next() == entry
        assert await scheduler.pending() == 0

    async def test_dispatch_on_empty_returns_none(self) -> None:
        scheduler = SchedulerService(a_frontier())
        assert await scheduler.dispatch_next() is None
        assert await scheduler.is_idle() is True

    async def test_dispatch_respects_priority(self) -> None:
        scheduler = SchedulerService(a_frontier())
        await scheduler.submit(an_entry("low", CrawlPriority.LOW))
        await scheduler.submit(an_entry("high", CrawlPriority.HIGH))
        dispatched = await scheduler.dispatch_next()
        assert dispatched is not None
        assert dispatched.priority is CrawlPriority.HIGH

    async def test_peek_next_does_not_consume(self) -> None:
        scheduler = SchedulerService(a_frontier())
        await scheduler.submit(an_entry("a"))
        assert await scheduler.peek_next() is not None
        assert await scheduler.pending() == 1

    async def test_backpressure_propagates_to_the_caller(self) -> None:
        # The scheduler must not swallow a full frontier.
        scheduler = SchedulerService(a_frontier(max_size=1))
        await scheduler.submit(an_entry("a"))
        with pytest.raises(FrontierFullError):
            await scheduler.submit(an_entry("b"))

    async def test_snapshot_is_exposed(self) -> None:
        scheduler = SchedulerService(a_frontier(max_size=8))
        await scheduler.submit(an_entry("a", CrawlPriority.HIGH))
        snapshot = await scheduler.snapshot()
        assert snapshot.depth == 1
        assert snapshot.count_for(CrawlPriority.HIGH) == 1
        assert snapshot.capacity == 8


class TestForwardingEnvelope:
    def test_exposes_url_and_priority_from_the_entry(self) -> None:
        entry = an_entry("a", CrawlPriority.HIGH)
        envelope = ForwardingEnvelope(destination_node=REMOTE, entry=entry)
        assert envelope.url == entry.url
        assert envelope.priority is CrawlPriority.HIGH
        assert envelope.destination_node == REMOTE

    def test_is_immutable(self) -> None:
        envelope = ForwardingEnvelope(destination_node=REMOTE, entry=an_entry("a"))
        with pytest.raises(dataclasses.FrozenInstanceError):
            envelope.destination_node = LOCAL  # type: ignore[misc]

    def test_metadata_is_immutable_even_if_a_dict_was_passed(self) -> None:
        source = {"trace": "abc"}
        envelope = ForwardingEnvelope(destination_node=REMOTE, entry=an_entry("a"), metadata=source)
        with pytest.raises(TypeError):
            envelope.metadata["trace"] = "changed"  # type: ignore[index]
        source["trace"] = "mutated"
        assert envelope.metadata["trace"] == "abc"

    def test_metadata_defaults_to_empty(self) -> None:
        assert ForwardingEnvelope(destination_node=REMOTE, entry=an_entry("a")).metadata == {}

    def test_carries_the_whole_entry_losslessly(self) -> None:
        # A receiving node must be able to enqueue it with depth and parent
        # intact, so the payload is the QueueEntry itself.
        entry = QueueEntry(
            url=URL("https://example.com/a"),
            depth=4,
            discovered_at=NOW,
            priority=CrawlPriority.LOW,
            parent=URL("https://example.com/"),
        )
        envelope = ForwardingEnvelope(destination_node=REMOTE, entry=entry)
        assert envelope.entry.depth == 4
        assert envelope.entry.parent == URL("https://example.com/")
        assert envelope.entry.discovered_at == NOW

    def test_compares_by_value(self) -> None:
        entry = an_entry("a")
        # Identity and creation time are part of the value, so they have to be
        # pinned for two envelopes to be equal. That is the point of them: an
        # envelope is a transmission unit, not a description of a URL.
        identity = EnvelopeID.generate()
        assert ForwardingEnvelope(
            destination_node=REMOTE, entry=entry, envelope_id=identity, created_at=NOW
        ) == ForwardingEnvelope(
            destination_node=REMOTE, entry=entry, envelope_id=identity, created_at=NOW
        )

    def test_each_envelope_gets_its_own_identity(self) -> None:
        # Two envelopes for one entry are two separate pieces of work to
        # deliver, not one delivered twice. Recognising them as the same page
        # is crawl deduplication, at another layer entirely.
        entry = an_entry("a")
        first = ForwardingEnvelope(destination_node=REMOTE, entry=entry)
        second = ForwardingEnvelope(destination_node=REMOTE, entry=entry)
        assert first.envelope_id != second.envelope_id

    def test_records_when_it_was_packaged(self) -> None:
        envelope = ForwardingEnvelope(destination_node=REMOTE, entry=an_entry("a"), created_at=NOW)
        assert envelope.created_at == NOW


class TestRoutingDecision:
    async def test_locally_owned_url_is_enqueued_and_returns_none(self) -> None:
        router, scheduler, ring = build_pipeline()
        local_host = find_domain_owned_by(ring, LOCAL)
        result = await router.route(URL(f"https://{local_host}/page"))
        assert result is None
        assert await scheduler.pending() == 1

    async def test_remote_url_produces_an_envelope_and_is_not_enqueued(self) -> None:
        router, scheduler, ring = build_pipeline()
        remote_host = find_domain_owned_by(ring, REMOTE)
        result = await router.route(URL(f"https://{remote_host}/page"))
        assert isinstance(result, ForwardingEnvelope)
        assert result.destination_node == REMOTE
        assert await scheduler.pending() == 0

    async def test_envelope_carries_priority_and_depth(self) -> None:
        router, _, ring = build_pipeline()
        remote_host = find_domain_owned_by(ring, REMOTE)
        envelope = await router.route(
            URL(f"https://{remote_host}/page"),
            depth=3,
            priority=CrawlPriority.HIGH,
            parent=URL(f"https://{remote_host}/"),
        )
        assert envelope is not None
        assert envelope.priority is CrawlPriority.HIGH
        assert envelope.entry.depth == 3
        assert envelope.entry.parent == URL(f"https://{remote_host}/")

    async def test_envelope_carries_metadata(self) -> None:
        router, _, ring = build_pipeline()
        remote_host = find_domain_owned_by(ring, REMOTE)
        envelope = await router.route(URL(f"https://{remote_host}/page"), metadata={"trace": "t-1"})
        assert envelope is not None
        assert envelope.metadata["trace"] == "t-1"

    async def test_owns_agrees_with_routing(self) -> None:
        router, _, ring = build_pipeline()
        local_url = URL(f"https://{find_domain_owned_by(ring, LOCAL)}/x")
        remote_url = URL(f"https://{find_domain_owned_by(ring, REMOTE)}/x")
        assert router.owns(local_url) is True
        assert router.owns(remote_url) is False

    async def test_routing_without_registered_nodes_raises(self) -> None:
        empty_ring = ConsistentHashRing()
        scheduler = SchedulerService(a_frontier())
        router = RoutingService(HashRingOwnershipResolver(empty_ring), scheduler, LOCAL)
        with pytest.raises(HashRingError):
            await router.route(URL("https://example.com/"))

    async def test_backpressure_propagates_through_routing(self) -> None:
        router, _, ring = build_pipeline(max_size=1)
        local_host = find_domain_owned_by(ring, LOCAL)
        await router.route(URL(f"https://{local_host}/one"))
        with pytest.raises(FrontierFullError):
            await router.route(URL(f"https://{local_host}/two"))


class TestNormalisationBeforeRouting:
    async def test_queued_url_is_the_canonical_form(self) -> None:
        router, scheduler, ring = build_pipeline()
        local_host = find_domain_owned_by(ring, LOCAL)
        await router.route(URL(f"HTTPS://{local_host.upper()}:443/page#frag"))
        entry = await scheduler.dispatch_next()
        assert entry is not None
        assert entry.url == URL(f"https://{local_host}/page")

    async def test_spelling_variants_route_to_the_same_node(self) -> None:
        # Ownership must be decided on the canonical form, or one host could
        # be split across two nodes.
        router, _, ring = build_pipeline()
        remote_host = find_domain_owned_by(ring, REMOTE)
        variants = [
            f"https://{remote_host}/a",
            f"HTTPS://{remote_host.upper()}/a",
            f"https://{remote_host}:443/a#top",
        ]
        destinations = set()
        for variant in variants:
            envelope = await router.route(URL(variant))
            assert envelope is not None
            destinations.add(envelope.destination_node)
        assert destinations == {REMOTE}

    async def test_forwarded_url_is_normalised(self) -> None:
        router, _, ring = build_pipeline()
        remote_host = find_domain_owned_by(ring, REMOTE)
        envelope = await router.route(URL(f"https://{remote_host}:443/a#frag"))
        assert envelope is not None
        assert envelope.url == URL(f"https://{remote_host}/a")


class TestOwnershipIntegration:
    async def test_every_url_goes_either_local_or_remote_exactly_once(self) -> None:
        router, scheduler, _ring = build_pipeline(max_size=10_000)
        forwarded: list[ForwardingEnvelope] = []
        total = 300
        for index in range(total):
            result = await router.route(URL(f"https://site{index:05d}.example/p"))
            if result is not None:
                forwarded.append(result)
        queued = await scheduler.pending()
        assert queued + len(forwarded) == total
        assert queued > 0 and len(forwarded) > 0, "expected a mix of local and remote"

    async def test_forwarded_urls_are_never_owned_locally(self) -> None:
        router, _, _ring = build_pipeline(max_size=10_000)
        for index in range(300):
            result = await router.route(URL(f"https://site{index:05d}.example/p"))
            if result is not None:
                assert result.destination_node != LOCAL

    async def test_membership_change_redirects_routing(self) -> None:
        router, scheduler, ring = build_pipeline(max_size=10_000)
        host = find_domain_owned_by(ring, REMOTE)
        assert await router.route(URL(f"https://{host}/a")) is not None

        # Remove the owner: the URL becomes local, with no router changes.
        ring.remove_node(REMOTE)
        assert await router.route(URL(f"https://{host}/a")) is None
        assert await scheduler.pending() == 1


class TestEndToEndPipeline:
    async def test_submitted_url_reaches_dispatch(self) -> None:
        router, scheduler, ring = build_pipeline()
        local_host = find_domain_owned_by(ring, LOCAL)
        url = URL(f"https://{local_host}/page")

        assert await router.route(url, depth=2, priority=CrawlPriority.HIGH) is None
        dispatched = await scheduler.dispatch_next()

        assert dispatched is not None
        assert dispatched.url == url
        assert dispatched.depth == 2
        assert dispatched.priority is CrawlPriority.HIGH
        assert dispatched.discovered_at == NOW
        assert await scheduler.is_idle() is True

    async def test_pipeline_dispatches_in_priority_order(self) -> None:
        router, scheduler, ring = build_pipeline()
        local_host = find_domain_owned_by(ring, LOCAL)
        await router.route(URL(f"https://{local_host}/low"), priority=CrawlPriority.LOW)
        await router.route(URL(f"https://{local_host}/high"), priority=CrawlPriority.HIGH)

        first = await scheduler.dispatch_next()
        second = await scheduler.dispatch_next()
        assert first is not None and second is not None
        assert first.url.value.endswith("/high")
        assert second.url.value.endswith("/low")

    async def test_nothing_beyond_dispatch_is_attempted(self) -> None:
        # Dispatch hands back a QueueEntry and stops; no fetching exists yet.
        router, scheduler, ring = build_pipeline()
        local_host = find_domain_owned_by(ring, LOCAL)
        await router.route(URL(f"https://{local_host}/page"))
        assert isinstance(await scheduler.dispatch_next(), QueueEntry)
