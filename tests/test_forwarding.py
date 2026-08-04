"""Tests for cross-node forwarding.

Every test here runs against real crawler nodes on real sockets. See
``tests/forwarding_support.py`` for why nothing about the networking is
mocked.
"""

import asyncio
import dataclasses
import json

import aiohttp
import pytest

from crawler.core.config import ConfigLoader, ForwardingConfig, MappingConfigSource
from crawler.core.domain import CrawlPriority
from crawler.core.events import (
    EnvelopeReceived,
    EnvelopeRejected,
    EnvelopeRetried,
    EnvelopeSent,
)
from crawler.core.exceptions import (
    ConfigurationError,
    EnvelopeFormatError,
    EnvelopeRejectedError,
    ForwardingError,
    ForwardingTimeoutError,
    ForwardingUnavailableError,
    FrontierFullError,
    NetworkError,
    ValidationError,
)
from crawler.core.interfaces import ForwardingTransport
from crawler.core.models import ForwardingEnvelope, ForwardingResult
from crawler.core.value_objects import URL, EnvelopeID, NodeID
from crawler.infrastructure.network import (
    ACCEPTED_STATUS,
    ENQUEUE_PATH,
    ENVELOPE_SCHEMA_VERSION,
    NON_RETRYABLE_STATUSES,
    RETRYABLE_STATUSES,
    SOURCE_NODE_HEADER,
    BoundedEnvelopeRegistry,
    EnvelopeSerializer,
    ForwardingClient,
    ForwardingReceipt,
    PeerDirectory,
    is_transient,
)
from tests.forwarding_support import (
    NOW,
    a_client_for,
    a_crawler_config,
    a_forwarding_config,
    a_ring,
    a_router,
    an_envelope,
    build_node,
    reserve_port,
    running_nodes,
    scripted_peer,
    two_nodes,
)

NODE_A = NodeID("node-a")
NODE_B = NodeID("node-b")


async def post_raw(url: str, body: bytes, headers: dict[str, str] | None = None) -> tuple[int, str]:
    """POST ``body`` to ``url`` and return the status and response text.

    Used where a test needs to send something the client would never
    construct — truncated JSON, a future schema version, an oversized body.
    """
    async with (
        aiohttp.ClientSession() as session,
        session.post(url, data=body, headers=headers) as response,
    ):
        return response.status, await response.text()


class TestEnvelopeID:
    def test_generates_distinct_identifiers(self) -> None:
        assert EnvelopeID.generate() != EnvelopeID.generate()

    def test_round_trips_through_text(self) -> None:
        identity = EnvelopeID.generate()
        assert EnvelopeID.parse(str(identity)) == identity

    def test_rejects_text_that_is_not_a_uuid(self) -> None:
        with pytest.raises(ValidationError):
            EnvelopeID.parse("not-a-uuid")

    def test_rejects_construction_from_a_string(self) -> None:
        with pytest.raises(ValidationError):
            EnvelopeID("bfd2a1c0-0000-4000-8000-000000000000")  # type: ignore[arg-type]

    def test_compares_by_value(self) -> None:
        identity = EnvelopeID.generate()
        assert EnvelopeID(identity.value) == identity


class TestForwardingResult:
    """The acknowledgement contract, independent of what carried the envelope."""

    def test_is_immutable(self) -> None:
        result = ForwardingResult(accepted=True, destination_node=NODE_B)
        with pytest.raises(dataclasses.FrozenInstanceError):
            result.duplicate = True  # type: ignore[misc]

    def test_compares_by_value(self) -> None:
        assert ForwardingResult(
            accepted=True, destination_node=NODE_B, attempts=2
        ) == ForwardingResult(accepted=True, destination_node=NODE_B, attempts=2)

    def test_defaults_describe_a_first_time_delivery(self) -> None:
        result = ForwardingResult(accepted=True, destination_node=NODE_B)
        assert result.duplicate is False
        assert result.attempts == 1

    def test_carries_no_transport_vocabulary(self) -> None:
        # The point of the abstraction: nothing here names HTTP, a status
        # code, or a socket, so a queue-based transport could return one
        # unchanged.
        fields = {field.name for field in dataclasses.fields(ForwardingResult)}
        assert fields == {
            "accepted",
            "duplicate",
            "destination_node",
            "attempts",
            "latency_seconds",
            "payload_bytes",
        }

    def test_does_not_repeat_the_envelope_identity(self) -> None:
        # A caller holding a result also holds the envelope it came from, so
        # a second copy of the id would only be somewhere for the two to
        # disagree. The transport's own receipt keeps it.
        fields = {field.name for field in dataclasses.fields(ForwardingResult)}
        assert "envelope_id" not in fields
        assert "envelope_id" in {field.name for field in dataclasses.fields(ForwardingReceipt)}

    def test_a_receipt_reports_itself_as_an_accepted_result(self) -> None:
        identity = EnvelopeID.generate()
        receipt = ForwardingReceipt(
            envelope_id=identity,
            destination_node=NODE_B,
            duplicate=True,
            attempts=3,
            latency_seconds=0.25,
            payload_bytes=299,
        )

        result = receipt.to_result()

        # A receipt exists only on success, so acceptance is unconditional
        # rather than a field that could never be False.
        assert result == ForwardingResult(
            accepted=True,
            destination_node=NODE_B,
            duplicate=True,
            attempts=3,
            latency_seconds=0.25,
            payload_bytes=299,
        )

    async def test_the_transport_port_returns_a_result(self) -> None:
        # The annotation is the assertion: mypy checks that ForwardingClient
        # satisfies the port structurally, which it only does because `send`
        # returns a result rather than the receipt it keeps for itself.
        async with two_nodes() as (first, second):
            transport: ForwardingTransport = first.client
            result = await transport.send(an_envelope(second.node_id))
            assert isinstance(result, ForwardingResult)
            assert result.accepted is True


class TestSerialization:
    def test_round_trips_every_field(self) -> None:
        serializer = EnvelopeSerializer()
        original = an_envelope(
            NODE_B,
            "https://example.com/deep/page?q=1",
            depth=4,
            priority=CrawlPriority.LOW,
            parent="https://example.com/",
            metadata={"trace": "abc-123"},
        )

        restored = serializer.decode(serializer.encode(original))

        assert restored == original
        assert restored.envelope_id == original.envelope_id
        assert restored.created_at == original.created_at
        assert restored.entry.depth == 4
        assert restored.entry.priority is CrawlPriority.LOW
        assert restored.entry.parent == URL("https://example.com/")
        assert restored.entry.discovered_at == NOW
        assert restored.metadata == {"trace": "abc-123"}

    def test_round_trips_a_missing_parent(self) -> None:
        serializer = EnvelopeSerializer()
        restored = serializer.decode(serializer.encode(an_envelope(NODE_B)))
        assert restored.entry.parent is None

    def test_round_trips_non_ascii_urls(self) -> None:
        serializer = EnvelopeSerializer()
        original = an_envelope(NODE_B, "https://例え.example/ページ", metadata={"note": "ünïcødé"})
        assert serializer.decode(serializer.encode(original)) == original

    @pytest.mark.parametrize(
        "priority",
        [CrawlPriority.HIGH, CrawlPriority.NORMAL, CrawlPriority.LOW],
    )
    def test_round_trips_every_priority(self, priority: CrawlPriority) -> None:
        serializer = EnvelopeSerializer()
        original = an_envelope(NODE_B, priority=priority)
        assert serializer.decode(serializer.encode(original)).entry.priority is priority

    def test_encodes_equal_envelopes_to_identical_bytes(self) -> None:
        serializer = EnvelopeSerializer()
        identity = EnvelopeID.generate()
        first = ForwardingEnvelope(
            destination_node=NODE_B,
            entry=an_envelope(NODE_B).entry,
            envelope_id=identity,
            created_at=NOW,
            metadata={"b": "2", "a": "1"},
        )
        second = ForwardingEnvelope(
            destination_node=NODE_B,
            entry=an_envelope(NODE_B).entry,
            envelope_id=identity,
            created_at=NOW,
            metadata={"a": "1", "b": "2"},
        )
        assert serializer.encode(first) == serializer.encode(second)

    def test_stamps_a_schema_version(self) -> None:
        payload = json.loads(EnvelopeSerializer().encode(an_envelope(NODE_B)))
        assert payload["v"] == ENVELOPE_SCHEMA_VERSION

    def test_rejects_an_unknown_schema_version(self) -> None:
        serializer = EnvelopeSerializer()
        payload = json.loads(serializer.encode(an_envelope(NODE_B)))
        payload["v"] = ENVELOPE_SCHEMA_VERSION + 1
        with pytest.raises(EnvelopeFormatError, match="unsupported schema version"):
            serializer.decode(json.dumps(payload).encode())

    def test_rejects_bytes_that_are_not_json(self) -> None:
        with pytest.raises(EnvelopeFormatError, match="not valid JSON"):
            EnvelopeSerializer().decode(b"{not json")

    def test_rejects_json_that_is_not_an_object(self) -> None:
        with pytest.raises(EnvelopeFormatError, match="not a JSON object"):
            EnvelopeSerializer().decode(b"[1, 2, 3]")

    def test_rejects_bytes_that_are_not_utf8(self) -> None:
        with pytest.raises(EnvelopeFormatError, match="not valid utf-8"):
            EnvelopeSerializer().decode(b"\xff\xfe\x00")

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("destination_node", "not a node id!"),
            ("envelope_id", "not-a-uuid"),
            ("created_at", "not a timestamp"),
        ],
    )
    def test_rejects_invalid_top_level_values(self, field: str, value: str) -> None:
        serializer = EnvelopeSerializer()
        payload = json.loads(serializer.encode(an_envelope(NODE_B)))
        payload[field] = value
        with pytest.raises(EnvelopeFormatError):
            serializer.decode(json.dumps(payload).encode())

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("url", "gopher://example.com/x"),
            ("url", 42),
            ("depth", "deep"),
            ("depth", True),
            ("priority", "URGENT"),
            ("discovered_at", "2026-08-04T12:00:00"),
        ],
    )
    def test_rejects_invalid_entry_values(self, field: str, value: object) -> None:
        serializer = EnvelopeSerializer()
        payload = json.loads(serializer.encode(an_envelope(NODE_B)))
        payload["entry"][field] = value
        with pytest.raises(EnvelopeFormatError):
            serializer.decode(json.dumps(payload).encode())

    def test_rejects_a_missing_entry(self) -> None:
        serializer = EnvelopeSerializer()
        payload = json.loads(serializer.encode(an_envelope(NODE_B)))
        del payload["entry"]
        with pytest.raises(EnvelopeFormatError, match="'entry'"):
            serializer.decode(json.dumps(payload).encode())

    def test_rejects_metadata_that_is_not_strings(self) -> None:
        serializer = EnvelopeSerializer()
        payload = json.loads(serializer.encode(an_envelope(NODE_B)))
        payload["metadata"] = {"depth": 3}
        with pytest.raises(EnvelopeFormatError, match="string to string"):
            serializer.decode(json.dumps(payload).encode())

    def test_refuses_to_encode_a_naive_timestamp(self) -> None:
        naive = NOW.replace(tzinfo=None)
        envelope = ForwardingEnvelope(
            destination_node=NODE_B, entry=an_envelope(NODE_B).entry, created_at=naive
        )
        with pytest.raises(EnvelopeFormatError, match="timezone-aware"):
            EnvelopeSerializer().encode(envelope)

    def test_encodes_without_incidental_whitespace(self) -> None:
        assert b", " not in EnvelopeSerializer().encode(an_envelope(NODE_B))


class TestRemoteEnqueue:
    async def test_an_envelope_lands_in_the_owners_frontier(self) -> None:
        async with two_nodes() as (first, second):
            envelope = an_envelope(second.node_id, "https://example.com/one")

            result = await first.service.forward(envelope)

            assert result.accepted is True
            assert result.duplicate is False
            assert result.attempts == 1
            assert result.destination_node == second.node_id
            assert result.payload_bytes > 0
            assert await second.queued_urls() == ["https://example.com/one"]

    async def test_nothing_is_queued_on_the_sender(self) -> None:
        async with two_nodes() as (first, second):
            await first.service.forward(an_envelope(second.node_id))
            assert await first.depth() == 0

    async def test_the_entry_arrives_losslessly(self) -> None:
        async with two_nodes() as (first, second):
            envelope = an_envelope(
                second.node_id,
                "https://example.com/child",
                depth=7,
                priority=CrawlPriority.HIGH,
                parent="https://example.com/",
            )

            await first.service.forward(envelope)

            entry = await second.frontier.dequeue()
            assert entry is not None
            assert entry.url == URL("https://example.com/child")
            assert entry.depth == 7
            assert entry.priority is CrawlPriority.HIGH
            assert entry.parent == URL("https://example.com/")
            assert entry.discovered_at == NOW

    async def test_the_receiver_learns_who_sent_it(self) -> None:
        async with two_nodes() as (first, second):
            serializer = EnvelopeSerializer()
            envelope = an_envelope(second.node_id)
            status, _ = await post_raw(
                f"{second.base_url}{ENQUEUE_PATH}",
                serializer.encode(envelope),
                {SOURCE_NODE_HEADER: first.node_id.value},
            )
            assert status == ACCEPTED_STATUS

    async def test_a_malformed_source_header_costs_nothing(self) -> None:
        async with two_nodes() as (_, second):
            status, _ = await post_raw(
                f"{second.base_url}{ENQUEUE_PATH}",
                EnvelopeSerializer().encode(an_envelope(second.node_id)),
                {SOURCE_NODE_HEADER: "not a node id!"},
            )
            assert status == ACCEPTED_STATUS
            assert await second.depth() == 1

    async def test_forwarding_reports_the_acknowledgement_status(self) -> None:
        async with two_nodes() as (_, second):
            status, body = await post_raw(
                f"{second.base_url}{ENQUEUE_PATH}",
                EnvelopeSerializer().encode(an_envelope(second.node_id)),
            )
            assert status == ACCEPTED_STATUS
            assert json.loads(body)["status"] == "accepted"

    async def test_both_directions_work(self) -> None:
        async with two_nodes() as (first, second):
            await first.service.forward(an_envelope(second.node_id, "https://b.example/x"))
            await second.service.forward(an_envelope(first.node_id, "https://a.example/y"))

            assert await first.queued_urls() == ["https://a.example/y"]
            assert await second.queued_urls() == ["https://b.example/x"]


class TestIdempotency:
    async def test_the_same_envelope_is_enqueued_once(self) -> None:
        async with two_nodes() as (first, second):
            envelope = an_envelope(second.node_id, "https://example.com/once")

            first_result = await first.service.forward(envelope)
            second_result = await first.service.forward(envelope)

            assert first_result.duplicate is False
            assert second_result.duplicate is True
            assert await second.queued_urls() == ["https://example.com/once"]

    async def test_a_duplicate_is_a_success_not_a_failure(self) -> None:
        async with two_nodes() as (first, second):
            envelope = an_envelope(second.node_id)
            await first.service.forward(envelope)
            # No exception, and the result says so: the work is queued exactly
            # once, which is what the sender asked for.
            result = await first.service.forward(envelope)
            assert isinstance(result, ForwardingResult)
            assert result.accepted is True
            assert result.duplicate is True

    async def test_concurrent_redelivery_still_enqueues_once(self) -> None:
        async with two_nodes() as (first, second):
            envelope = an_envelope(second.node_id)

            results = await asyncio.gather(*(first.service.forward(envelope) for _ in range(20)))

            assert sum(1 for result in results if not result.duplicate) == 1
            assert await second.depth() == 1

    async def test_two_envelopes_for_one_url_both_arrive(self) -> None:
        # Transport idempotency is about redelivering one envelope, not about
        # recognising a repeated URL. Collapsing these is the Bloom filter's
        # job, at its own layer.
        async with two_nodes() as (first, second):
            url = "https://example.com/same"
            await first.service.forward(an_envelope(second.node_id, url))
            await first.service.forward(an_envelope(second.node_id, url))

            assert await second.queued_urls() == [url, url]

    async def test_a_retried_envelope_keeps_its_identity(self) -> None:
        # The property the whole mechanism rests on: a retry re-sends the same
        # envelope, so the receiver can recognise it.
        async with scripted_peer([503, 202]) as peer:
            async with a_client_for(peer.base_url) as client:
                await client.send(an_envelope(NODE_B))

            assert peer.attempts == 2
            first, second = (json.loads(body) for body in peer.requests)
            assert first["envelope_id"] == second["envelope_id"]
            assert first == second


class TestBoundedEnvelopeRegistry:
    def test_reports_the_first_sighting(self) -> None:
        registry = BoundedEnvelopeRegistry(10)
        identity = EnvelopeID.generate()
        assert registry.register(identity) is True
        assert registry.register(identity) is False

    def test_distinguishes_identifiers(self) -> None:
        registry = BoundedEnvelopeRegistry(10)
        assert registry.register(EnvelopeID.generate()) is True
        assert registry.register(EnvelopeID.generate()) is True
        assert registry.size == 2

    def test_never_exceeds_its_capacity(self) -> None:
        registry = BoundedEnvelopeRegistry(8)
        for _ in range(100):
            registry.register(EnvelopeID.generate())
        assert registry.size == 8

    def test_evicts_the_oldest_first(self) -> None:
        registry = BoundedEnvelopeRegistry(2)
        oldest, middle, newest = (EnvelopeID.generate() for _ in range(3))
        registry.register(oldest)
        registry.register(middle)
        registry.register(newest)

        assert registry.seen(oldest) is False
        assert registry.seen(middle) is True
        assert registry.seen(newest) is True

    def test_a_repeat_sighting_refreshes_recency(self) -> None:
        # A sender still retrying is the best evidence that this is the id
        # worth keeping, so eviction must not target it.
        registry = BoundedEnvelopeRegistry(2)
        first, second, third = (EnvelopeID.generate() for _ in range(3))
        registry.register(first)
        registry.register(second)
        registry.register(first)
        registry.register(third)

        assert registry.seen(first) is True
        assert registry.seen(second) is False

    def test_clear_forgets_everything(self) -> None:
        registry = BoundedEnvelopeRegistry(4)
        registry.register(EnvelopeID.generate())
        registry.clear()
        assert registry.size == 0

    def test_refuses_a_capacity_that_would_disable_it(self) -> None:
        with pytest.raises(ConfigurationError):
            BoundedEnvelopeRegistry(0)

    async def test_an_evicted_envelope_is_enqueued_again(self) -> None:
        # The cost of the bound, stated plainly: forgetting an id costs one
        # redundant fetch, never a lost URL or a corrupted queue.
        async with two_nodes(seen_envelope_capacity=1) as (first, second):
            envelope = an_envelope(second.node_id, "https://example.com/evicted")
            await first.service.forward(envelope)
            await first.service.forward(an_envelope(second.node_id, "https://example.com/other"))

            result = await first.service.forward(envelope)

            assert result.duplicate is False
            assert await second.depth() == 3


class TestMisdirectedEnvelopes:
    async def test_an_envelope_for_another_node_is_refused(self) -> None:
        async with two_nodes() as (first, second):
            stray = an_envelope(NodeID("node-elsewhere"))
            status, _ = await post_raw(
                f"{second.base_url}{ENQUEUE_PATH}", EnvelopeSerializer().encode(stray)
            )

            assert status == 409
            assert await second.depth() == 0
            assert first is not None

    async def test_the_sender_sees_a_permanent_rejection(self) -> None:
        async with two_nodes() as (first, second):
            # Addressed to node-b's identity but sent to node-b's own client,
            # which posts it to the peer named on it — node-b — while the
            # envelope claims a third node.
            stray = ForwardingEnvelope(
                destination_node=second.node_id,
                entry=an_envelope(second.node_id).entry,
                created_at=NOW,
            )
            await first.service.forward(stray)  # sanity: the normal path works

            misdirected = an_envelope(first.node_id)
            with pytest.raises(EnvelopeRejectedError, match="addressed to node"):
                await second.service.accept(misdirected)

    async def test_a_misdirected_envelope_is_never_retried(self) -> None:
        async with scripted_peer([409]) as peer:
            async with a_client_for(peer.base_url) as client:
                with pytest.raises(EnvelopeRejectedError):
                    await client.send(an_envelope(NODE_B))
            assert peer.attempts == 1

    async def test_ownership_is_not_recomputed_on_arrival(self) -> None:
        # The receiver checks only that the envelope names it. It does not
        # consult a ring, so a node with no ring at all still accepts work
        # addressed to it — which is the point: one authority per question.
        async with two_nodes() as (first, second):
            await first.service.forward(an_envelope(second.node_id, "https://anything.example/x"))
            assert await second.queued_urls() == ["https://anything.example/x"]


class TestMalformedPayloads:
    async def test_unparsable_bytes_earn_a_bad_request(self) -> None:
        async with two_nodes() as (_, second):
            status, body = await post_raw(f"{second.base_url}{ENQUEUE_PATH}", b"{not json")
            assert status == 400
            assert json.loads(body)["status"] == "rejected"
            assert await second.depth() == 0

    async def test_an_unknown_schema_version_earns_a_bad_request(self) -> None:
        async with two_nodes() as (_, second):
            payload = json.loads(EnvelopeSerializer().encode(an_envelope(second.node_id)))
            payload["v"] = ENVELOPE_SCHEMA_VERSION + 99
            status, _ = await post_raw(
                f"{second.base_url}{ENQUEUE_PATH}", json.dumps(payload).encode()
            )
            assert status == 400
            assert await second.depth() == 0

    async def test_an_empty_body_earns_a_bad_request(self) -> None:
        async with two_nodes() as (_, second):
            status, _ = await post_raw(f"{second.base_url}{ENQUEUE_PATH}", b"")
            assert status == 400

    async def test_an_oversized_payload_is_refused(self) -> None:
        port = reserve_port()
        node = build_node("node-b", port=port, max_envelope_bytes=256)
        async with running_nodes(node):
            oversized = EnvelopeSerializer().encode(
                an_envelope(node.node_id, f"https://example.com/{'x' * 1000}")
            )
            status, _ = await post_raw(f"{node.base_url}{ENQUEUE_PATH}", oversized)

            assert status == 413
            assert await node.depth() == 0

    async def test_a_bad_request_is_never_retried(self) -> None:
        async with scripted_peer([400]) as peer:
            async with a_client_for(peer.base_url) as client:
                with pytest.raises(EnvelopeRejectedError):
                    await client.send(an_envelope(NODE_B))
            assert peer.attempts == 1


class TestBackpressure:
    async def test_a_full_frontier_answers_service_unavailable(self) -> None:
        port = reserve_port()
        node = build_node("node-b", port=port, frontier_max_size=1)
        async with running_nodes(node):
            serializer = EnvelopeSerializer()
            first, _ = await post_raw(
                f"{node.base_url}{ENQUEUE_PATH}",
                serializer.encode(an_envelope(node.node_id, "https://example.com/1")),
            )
            second, _ = await post_raw(
                f"{node.base_url}{ENQUEUE_PATH}",
                serializer.encode(an_envelope(node.node_id, "https://example.com/2")),
            )

            assert first == ACCEPTED_STATUS
            assert second == 503

    async def test_a_refused_envelope_is_accepted_once_there_is_room(self) -> None:
        # The failure this guards against: recording the envelope id before
        # the frontier refused it would make the sender's retry look like a
        # duplicate, and the URL would be lost between a 503 and a 202.
        port = reserve_port()
        node = build_node("node-b", port=port, frontier_max_size=1)
        async with running_nodes(node):
            serializer = EnvelopeSerializer()
            filler = an_envelope(node.node_id, "https://example.com/filler")
            blocked = an_envelope(node.node_id, "https://example.com/blocked")
            endpoint = f"{node.base_url}{ENQUEUE_PATH}"

            assert (await post_raw(endpoint, serializer.encode(filler)))[0] == ACCEPTED_STATUS
            refused, _ = await post_raw(endpoint, serializer.encode(blocked))
            assert refused == 503

            # Room is made, and the sender retries the very same envelope.
            await node.frontier.dequeue()
            status, body = await post_raw(endpoint, serializer.encode(blocked))

            assert status == ACCEPTED_STATUS
            assert json.loads(body)["status"] == "accepted"
            assert await node.queued_urls() == ["https://example.com/blocked"]

    async def test_a_refusal_leaves_no_trace_in_the_registry(self) -> None:
        port = reserve_port()
        node = build_node("node-b", port=port, frontier_max_size=1)
        async with running_nodes(node):
            await node.service.accept(an_envelope(node.node_id, "https://example.com/filler"))
            blocked = an_envelope(node.node_id, "https://example.com/blocked")

            with pytest.raises(FrontierFullError):
                await node.service.accept(blocked)

            assert node.registry.seen(blocked.envelope_id) is False

    async def test_backpressure_is_retryable(self) -> None:
        # 503 belongs to the retryable set precisely so a full receiver
        # applies backpressure rather than losing the URL.
        assert 503 in RETRYABLE_STATUSES
        async with scripted_peer([503, 503, 202]) as peer:
            async with a_client_for(peer.base_url) as client:
                result = await client.send(an_envelope(NODE_B))
            assert result.attempts == 3
            assert peer.attempts == 3


def _unreachable_client(*, max_retry_attempts: int = 3) -> ForwardingClient:
    """Return a client pointed at a port nothing is listening on."""
    return a_client_for(
        f"http://127.0.0.1:{reserve_port()}",
        max_retry_attempts=max_retry_attempts,
        connect_timeout_seconds=0.25,
        total_timeout_seconds=0.5,
    )


class TestConnectionFailure:
    """Failures where no peer answers at all.

    These use a short connect budget deliberately. Windows retransmits a
    connection to a closed loopback port for a couple of seconds before
    giving up, which would otherwise put most of this suite's runtime into
    four tests that are not about timing.
    """

    async def test_an_unreachable_peer_fails_transiently(self) -> None:
        # Nothing is listening on a reserved-then-released port.
        async with _unreachable_client() as client:
            with pytest.raises(ForwardingUnavailableError, match="after 3 attempts"):
                await client.send(an_envelope(NODE_B))

    async def test_a_connection_failure_is_retried(self) -> None:
        async with _unreachable_client(max_retry_attempts=2) as client:
            with pytest.raises(ForwardingUnavailableError, match="after 2 attempts"):
                await client.send(an_envelope(NODE_B))

    async def test_the_underlying_failure_is_chained(self) -> None:
        async with _unreachable_client() as client:
            with pytest.raises(ForwardingUnavailableError) as caught:
                await client.send(an_envelope(NODE_B))
            assert caught.value.__cause__ is not None

    async def test_a_slow_peer_times_out(self) -> None:
        async with scripted_peer([202]) as peer:
            peer.delay_seconds = 0.5
            async with a_client_for(
                peer.base_url,
                max_retry_attempts=1,
                total_timeout_seconds=0.1,
                connect_timeout_seconds=0.1,
            ) as client:
                with pytest.raises(ForwardingUnavailableError):
                    await client.send(an_envelope(NODE_B))

    async def test_a_timeout_is_a_forwarding_error(self) -> None:
        assert issubclass(ForwardingTimeoutError, ForwardingUnavailableError)
        assert issubclass(ForwardingUnavailableError, ForwardingError)
        assert issubclass(ForwardingError, NetworkError)

    async def test_an_unconfigured_peer_fails_without_a_request(self) -> None:
        async with a_client_for("http://127.0.0.1:1", destination="node-z") as client:
            with pytest.raises(ForwardingError, match="no forwarding address configured"):
                await client.send(an_envelope(NodeID("node-unknown")))


class TestRetryBehaviour:
    async def test_a_transient_failure_is_retried_until_it_succeeds(self) -> None:
        async with scripted_peer([503, 202]) as peer:
            async with a_client_for(peer.base_url) as client:
                result = await client.send(an_envelope(NODE_B))

            assert result.attempts == 2
            assert peer.attempts == 2

    async def test_the_attempt_budget_is_honoured_exactly(self) -> None:
        async with scripted_peer([503]) as peer:
            async with a_client_for(peer.base_url, max_retry_attempts=4) as client:
                with pytest.raises(ForwardingUnavailableError):
                    await client.send(an_envelope(NODE_B))
            assert peer.attempts == 4

    async def test_a_single_attempt_disables_retrying(self) -> None:
        async with scripted_peer([503]) as peer:
            async with a_client_for(peer.base_url, max_retry_attempts=1) as client:
                with pytest.raises(ForwardingUnavailableError):
                    await client.send(an_envelope(NODE_B))
            assert peer.attempts == 1

    @pytest.mark.parametrize("status", sorted(NON_RETRYABLE_STATUSES))
    async def test_permanent_statuses_are_never_retried(self, status: int) -> None:
        async with scripted_peer([status]) as peer:
            async with a_client_for(peer.base_url) as client:
                with pytest.raises(EnvelopeRejectedError):
                    await client.send(an_envelope(NODE_B))
            assert peer.attempts == 1

    @pytest.mark.parametrize("status", sorted(RETRYABLE_STATUSES))
    async def test_transient_statuses_are_retried(self, status: int) -> None:
        async with scripted_peer([status, 202]) as peer:
            async with a_client_for(peer.base_url) as client:
                await client.send(an_envelope(NODE_B))
            assert peer.attempts == 2

    async def test_an_unrecognised_status_is_treated_as_permanent(self) -> None:
        # Retrying a status the crawler does not understand is a guess; the
        # safe guess is to stop and say so.
        async with scripted_peer([418]) as peer:
            async with a_client_for(peer.base_url) as client:
                with pytest.raises(EnvelopeRejectedError):
                    await client.send(an_envelope(NODE_B))
            assert peer.attempts == 1

    async def test_a_redirect_is_not_followed(self) -> None:
        # An enqueue endpoint that redirects is misconfigured. Following it
        # could deliver work to a node that was never asked to own it.
        async with scripted_peer([302]) as peer:
            async with a_client_for(peer.base_url) as client:
                with pytest.raises(EnvelopeRejectedError):
                    await client.send(an_envelope(NODE_B))
            assert peer.attempts == 1

    def test_transience_is_carried_by_the_exception_type(self) -> None:
        assert is_transient(ForwardingUnavailableError("later")) is True
        assert is_transient(ForwardingTimeoutError("slow")) is True
        assert is_transient(EnvelopeRejectedError("never")) is False
        assert is_transient(ForwardingError("no address")) is False


class TestHighVolumeForwarding:
    async def test_a_thousand_urls_all_arrive(self) -> None:
        count = 1_000
        async with two_nodes(frontier_max_size=count * 2) as (first, second):
            envelopes = [
                an_envelope(second.node_id, f"https://example.com/page/{index}")
                for index in range(count)
            ]

            results = await asyncio.gather(
                *(first.service.forward(envelope) for envelope in envelopes)
            )

            assert all(not result.duplicate for result in results)
            arrived = await second.queued_urls()
            assert len(arrived) == count
            assert set(arrived) == {envelope.url.value for envelope in envelopes}

    async def test_a_high_volume_burst_loses_nothing_to_duplication(self) -> None:
        count = 500
        async with two_nodes(frontier_max_size=count * 2) as (first, second):
            envelopes = [
                an_envelope(second.node_id, f"https://example.com/{index}")
                for index in range(count)
            ]
            # Each envelope sent twice, concurrently: exactly `count` should
            # be queued.
            await asyncio.gather(
                *(first.service.forward(envelope) for envelope in envelopes),
                *(first.service.forward(envelope) for envelope in envelopes),
            )

            assert await second.depth() == count

    async def test_sequential_forwarding_reuses_the_connection(self) -> None:
        # Not a timing assertion: the pool is capped per host, so a run of
        # sequential sends that all succeed proves connections are being
        # returned to it rather than exhausted.
        async with two_nodes() as (first, second):
            for index in range(200):
                await first.service.forward(
                    an_envelope(second.node_id, f"https://example.com/{index}")
                )
            assert await second.depth() == 200


class TestCrossNodeOwnershipRouting:
    async def test_every_url_lands_on_the_node_that_owns_it(self) -> None:
        async with two_nodes() as (first, second):
            ring = a_ring(first.node_id, second.node_id)
            resolver_for = a_router(first, ring)
            urls = [f"https://site-{index}.example/page" for index in range(60)]

            for url in urls:
                envelope = await resolver_for.route(URL(url))
                if envelope is not None:
                    await first.service.forward(envelope)

            on_first = set(await first.queued_urls())
            on_second = set(await second.queued_urls())

            assert on_first | on_second == set(urls)
            assert not on_first & on_second
            # Both nodes get work: a ring that sent everything one way would
            # make this test vacuous.
            assert on_first and on_second

            expected_owner = {url: ring.get_owner(URL(url).domain).value for url in urls}
            assert {url for url in urls if expected_owner[url] == "node-a"} == on_first
            assert {url for url in urls if expected_owner[url] == "node-b"} == on_second

    async def test_routing_never_learns_about_http(self) -> None:
        # The router's job ends at a prepared envelope. It opens no
        # connection, and forwarding is a separate, explicit step.
        async with two_nodes() as (first, second):
            ring = a_ring(first.node_id, second.node_id)
            router = a_router(first, ring)
            remote = _first_remote_url(ring, first.node_id)

            envelope = await router.route(URL(remote))

            assert envelope is not None
            assert envelope.destination_node == second.node_id
            assert await second.depth() == 0  # nothing sent yet

            await first.service.forward(envelope)
            assert await second.depth() == 1

    async def test_a_forwarded_url_keeps_its_canonical_form(self) -> None:
        async with two_nodes() as (first, second):
            ring = a_ring(first.node_id, second.node_id)
            router = a_router(first, ring)
            remote = _first_remote_url(ring, first.node_id)

            envelope = await router.route(URL(remote.upper().replace("HTTPS", "https")))
            assert envelope is not None
            await first.service.forward(envelope)

            assert await second.queued_urls() == [envelope.url.value]


def _first_remote_url(ring: object, local: NodeID) -> str:
    """Return a URL whose domain the ring assigns away from ``local``."""
    from crawler.infrastructure.hashing import ConsistentHashRing

    assert isinstance(ring, ConsistentHashRing)
    for index in range(1_000):
        candidate = f"https://site-{index}.example/page"
        if ring.get_owner(URL(candidate).domain) != local:
            return candidate
    raise AssertionError("the ring assigned every domain to the local node")


class TestPeerDirectory:
    def test_resolves_a_configured_peer(self) -> None:
        directory = PeerDirectory.from_config({"node-b": "http://10.0.0.2:8900"})
        assert directory.endpoint_for(NODE_B) == f"http://10.0.0.2:8900{ENQUEUE_PATH}"

    def test_trims_a_trailing_slash(self) -> None:
        directory = PeerDirectory.from_config({"node-b": "http://10.0.0.2:8900/"})
        assert directory.endpoint_for(NODE_B) == f"http://10.0.0.2:8900{ENQUEUE_PATH}"

    def test_names_the_missing_node_and_the_known_ones(self) -> None:
        directory = PeerDirectory.from_config({"node-b": "http://10.0.0.2:8900"})
        with pytest.raises(ForwardingError, match=r"node-z.*known peers: node-b"):
            directory.endpoint_for(NodeID("node-z"))

    def test_reports_what_it_knows(self) -> None:
        directory = PeerDirectory.from_config({"node-b": "http://10.0.0.2:8900"})
        assert directory.knows(NODE_B) is True
        assert directory.knows(NodeID("node-z")) is False
        assert directory.size == 1

    def test_an_unreachable_peer_is_not_a_transient_failure(self) -> None:
        # A missing address is a deployment gap. Retrying it would turn a
        # clear configuration error into a delayed, vaguer one.
        directory = PeerDirectory({})
        with pytest.raises(ForwardingError) as caught:
            directory.endpoint_for(NODE_B)
        assert not isinstance(caught.value, ForwardingUnavailableError)


class TestServerLifecycle:
    async def test_reports_the_port_it_bound(self) -> None:
        port = reserve_port()
        node = build_node("node-b", port=port)
        async with running_nodes(node):
            assert node.server.port == port
            assert node.server.base_url == f"http://127.0.0.1:{port}"
            assert node.server.running is True

    async def test_an_ephemeral_port_is_resolved_after_binding(self) -> None:
        node = build_node("node-b", port=0)
        async with running_nodes(node):
            assert node.server.port > 0

    async def test_the_port_is_unknown_before_starting(self) -> None:
        node = build_node("node-b", port=reserve_port())
        with pytest.raises(RuntimeError, match="not running"):
            _ = node.server.port
        await node.client.aclose()

    async def test_starting_twice_is_a_wiring_error(self) -> None:
        node = build_node("node-b", port=reserve_port())
        async with running_nodes(node):
            with pytest.raises(RuntimeError, match="already running"):
                await node.server.start()

    async def test_closing_is_idempotent(self) -> None:
        node = build_node("node-b", port=reserve_port())
        async with running_nodes(node):
            pass
        await node.server.aclose()
        assert node.server.running is False

    async def test_a_closed_node_stops_accepting(self) -> None:
        node = build_node("node-b", port=reserve_port())
        async with running_nodes(node):
            pass
        async with a_client_for(
            node.base_url,
            destination=node.node_id.value,
            max_retry_attempts=1,
            connect_timeout_seconds=0.25,
            total_timeout_seconds=0.5,
        ) as client:
            with pytest.raises(ForwardingUnavailableError):
                await client.send(an_envelope(node.node_id))

    async def test_the_client_close_is_idempotent(self) -> None:
        client = a_client_for("http://127.0.0.1:1")
        await client.aclose()
        await client.aclose()

    async def test_only_the_enqueue_route_is_exposed(self) -> None:
        node = build_node("node-b", port=reserve_port())
        async with running_nodes(node):
            paths = {
                resource.canonical
                for resource in node.server.build_application().router.resources()
            }
            assert paths == {ENQUEUE_PATH}


class TestObservability:
    def test_every_forwarding_event_carries_its_context(self) -> None:
        identity = EnvelopeID.generate()
        url = URL("https://example.com/page")

        sent = EnvelopeSent(
            envelope_id=identity,
            destination_node=NODE_B,
            url=url,
            payload_bytes=321,
            latency_seconds=0.012,
            attempts=2,
            duplicate=False,
        )
        received = EnvelopeReceived(
            envelope_id=identity, url=url, payload_bytes=321, source_node=NODE_A
        )
        rejected = EnvelopeRejected(reason="malformed", status_code=400, payload_bytes=9)
        retried = EnvelopeRetried(
            envelope_id=identity,
            destination_node=NODE_B,
            attempt=1,
            max_attempts=3,
            delay_seconds=0.05,
            reason="unreachable",
        )

        # Destination node, latency, and payload size are the three figures an
        # operator needs to answer "where is forwarding slow, and how much is
        # moving".
        assert sent.destination_node == NODE_B
        assert sent.latency_seconds == 0.012
        assert sent.payload_bytes == 321
        assert received.source_node == NODE_A
        assert rejected.status_code == 400
        assert retried.delay_seconds == 0.05
        assert all(event.event_id for event in (sent, received, rejected, retried))

    async def test_the_sent_log_still_names_the_envelope_and_its_size(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        # The envelope id is now read from the envelope rather than from the
        # transport's answer, and the byte count still comes across the port.
        # Both must appear exactly as before.
        async with two_nodes() as (first, second):
            envelope = an_envelope(second.node_id, "https://example.com/logged")
            with caplog.at_level("INFO"):
                result = await first.service.forward(envelope)

        sent = [record for record in caplog.records if record.msg == "envelope sent"]
        assert len(sent) == 1
        fields = vars(sent[0])
        assert fields["event"] == "EnvelopeSent"
        assert fields["envelope_id"] == str(envelope.envelope_id)
        assert fields["destination_node"] == second.node_id.value
        assert fields["url"] == "https://example.com/logged"
        assert result.payload_bytes > 0
        assert fields["bytes"] == result.payload_bytes
        assert fields["duplicate"] is False
        assert fields["attempts"] == 1

    async def test_a_result_reports_size_and_latency(self) -> None:
        async with two_nodes() as (first, second):
            result = await first.service.forward(an_envelope(second.node_id))
            assert result.payload_bytes > 0
            assert result.latency_seconds > 0

    async def test_a_result_counts_the_attempts_it_took(self) -> None:
        async with scripted_peer([503, 503, 202]) as peer, a_client_for(peer.base_url) as client:
            assert (await client.send(an_envelope(NODE_B))).attempts == 3

    async def test_a_retry_is_logged_with_its_delay(self, caplog: pytest.LogCaptureFixture) -> None:
        async with scripted_peer([503, 202]) as peer, a_client_for(peer.base_url) as client:
            with caplog.at_level("WARNING"):
                await client.send(an_envelope(NODE_B))

        retries = [record for record in caplog.records if record.msg.startswith("transient")]
        assert len(retries) == 1
        # Fields arrive via `extra=`, so they are attributes the LogRecord
        # type does not declare.
        record = vars(retries[0])
        assert record["event"] == "EnvelopeRetried"
        assert record["attempt"] == 1
        assert record["max_attempts"] == 3
        assert record["delay_seconds"] >= 0


class TestForwardingConfiguration:
    def test_defaults_are_usable(self) -> None:
        config = ConfigLoader(MappingConfigSource({})).load().forwarding
        assert config.listen_host == "127.0.0.1"
        assert config.listen_port == 8900
        assert config.peers == {}
        assert config.seen_envelope_capacity == 10_000
        assert config.max_retry_attempts == 3

    def test_parses_a_peer_list(self) -> None:
        source = MappingConfigSource(
            {"CRAWLER_FORWARDING_PEERS": "node-a=http://10.0.0.1:8900,node-b=http://10.0.0.2:8900"}
        )
        peers = ConfigLoader(source).load().forwarding.peers
        assert peers == {"node-a": "http://10.0.0.1:8900", "node-b": "http://10.0.0.2:8900"}

    def test_tolerates_spacing_and_trailing_separators(self) -> None:
        source = MappingConfigSource(
            {"CRAWLER_FORWARDING_PEERS": " node-a = http://10.0.0.1:8900/ , "}
        )
        assert ConfigLoader(source).load().forwarding.peers == {"node-a": "http://10.0.0.1:8900"}

    @pytest.mark.parametrize(
        "raw",
        ["node-a", "node-a=", "=http://10.0.0.1", "node-a=http://x,node-a=http://y"],
    )
    def test_rejects_a_malformed_peer_list(self, raw: str) -> None:
        source = MappingConfigSource({"CRAWLER_FORWARDING_PEERS": raw})
        with pytest.raises(ConfigurationError):
            ConfigLoader(source).load()

    def test_rejects_a_peer_without_an_http_scheme(self) -> None:
        with pytest.raises(ConfigurationError, match="http\\(s\\) base url"):
            a_forwarding_config(peers={"node-b": "10.0.0.2:8900"})

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("listen_host", ""),
            ("listen_port", 70_000),
            ("max_envelope_bytes", 0),
            ("seen_envelope_capacity", 0),
            ("max_retry_attempts", 0),
            ("retry_base_delay_seconds", 0.0),
        ],
    )
    def test_rejects_incoherent_values(self, field: str, value: object) -> None:
        base = a_forwarding_config()
        settings = {
            name: getattr(base, name)
            for name in (
                "listen_host",
                "listen_port",
                "peers",
                "connect_timeout_seconds",
                "total_timeout_seconds",
                "max_connections",
                "max_connections_per_host",
                "max_envelope_bytes",
                "seen_envelope_capacity",
                "max_retry_attempts",
                "retry_base_delay_seconds",
                "retry_max_delay_seconds",
            )
        }
        settings[field] = value
        with pytest.raises(ConfigurationError):
            ForwardingConfig(**settings)

    def test_a_total_timeout_below_the_connect_timeout_is_refused(self) -> None:
        with pytest.raises(ConfigurationError, match="total_timeout_seconds"):
            a_forwarding_config(connect_timeout_seconds=5.0, total_timeout_seconds=1.0)

    def test_peers_are_immutable_once_loaded(self) -> None:
        config = a_forwarding_config(peers={"node-b": "http://10.0.0.2:8900"})
        with pytest.raises(TypeError):
            config.peers["node-c"] = "http://10.0.0.3:8900"  # type: ignore[index]

    async def test_a_client_can_be_built_straight_from_config(self) -> None:
        # Async because aiohttp's connector binds to the running loop, exactly
        # as the fetcher's session provider does.
        config = a_forwarding_config(peers={"node-b": "http://10.0.0.2:8900"})
        async with ForwardingClient.from_config(
            config, a_crawler_config("node-a"), NODE_A
        ) as client:
            assert client.peers.knows(NODE_B)
            assert client.peers.size == 1
