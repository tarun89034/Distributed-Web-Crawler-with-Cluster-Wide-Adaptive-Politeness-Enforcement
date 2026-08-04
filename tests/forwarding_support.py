"""Real crawler nodes on real sockets, for the forwarding tests.

Nothing about networking is mocked. Every test in ``test_forwarding.py``
starts one or more complete nodes — frontier, scheduler, registry, service,
server, client — and moves envelopes between them over loopback TCP.

Mocking the transport would verify only that the client calls the methods the
test author imagined. Connection pooling, timeout handling, status handling,
chunked bodies, and the server's own request parsing all live *inside*
aiohttp, and a mock deletes exactly the parts most likely to be wrong.

Ports are reserved from the ephemeral range before a node is built, because
each node's client has to be configured with its peers' addresses at
construction. A collision would surface as a loud "address already in use"
rather than a silent misbehaviour.
"""

import asyncio
import socket
from collections.abc import AsyncIterator, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Final

from aiohttp import web

from crawler.application.services import ForwardingService, RoutingService, SchedulerService
from crawler.core.config import CrawlerConfig, ForwardingConfig, FrontierConfig
from crawler.core.domain import CrawlPriority
from crawler.core.models import ForwardingEnvelope, QueueEntry
from crawler.core.value_objects import URL, NodeID
from crawler.infrastructure.hashing import ConsistentHashRing, HashRingOwnershipResolver
from crawler.infrastructure.network import (
    BoundedEnvelopeRegistry,
    EnvelopeSerializer,
    ForwardingClient,
    ForwardingServer,
)
from crawler.infrastructure.persistence import RetryPolicy
from crawler.infrastructure.scheduling import LocalFrontier

NOW: Final = datetime(2026, 8, 4, 12, 0, 0, tzinfo=UTC)

#: Deterministic retry bounds: jitter off so an attempt sequence is exact,
#: delays tiny so a retry test costs milliseconds rather than seconds.
TEST_RETRY_POLICY: Final = RetryPolicy(
    max_attempts=3,
    base_delay_seconds=0.001,
    max_delay_seconds=0.005,
    jitter=False,
)


def reserve_port() -> int:
    """Return a free TCP port on loopback.

    Bind, read the assigned port, release. The OS does not immediately reuse
    a just-released ephemeral port, and if it ever did the subsequent bind
    fails visibly rather than producing a confusing test result.
    """
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
    return port


def a_crawler_config(node_id: str) -> CrawlerConfig:
    """Return identity settings for a test node."""
    return CrawlerConfig(
        node_id=node_id,
        max_depth=3,
        max_concurrent_fetches=8,
        user_agent="DistributedCrawler/1.0",
        request_timeout_seconds=5.0,
    )


def a_forwarding_config(
    *,
    port: int = 0,
    peers: Mapping[str, str] | None = None,
    max_envelope_bytes: int = 64 * 1024,
    seen_envelope_capacity: int = 1_000,
    max_retry_attempts: int = 3,
    total_timeout_seconds: float = 5.0,
    connect_timeout_seconds: float = 2.0,
) -> ForwardingConfig:
    """Return forwarding settings with test-scale timeouts."""
    return ForwardingConfig(
        listen_host="127.0.0.1",
        listen_port=port,
        peers=peers if peers is not None else {},
        connect_timeout_seconds=connect_timeout_seconds,
        total_timeout_seconds=total_timeout_seconds,
        max_connections=32,
        max_connections_per_host=8,
        max_envelope_bytes=max_envelope_bytes,
        seen_envelope_capacity=seen_envelope_capacity,
        max_retry_attempts=max_retry_attempts,
        retry_base_delay_seconds=0.001,
        retry_max_delay_seconds=0.005,
    )


def an_entry(
    url: str = "https://example.com/page",
    *,
    depth: int = 0,
    priority: CrawlPriority = CrawlPriority.NORMAL,
    parent: str | None = None,
) -> QueueEntry:
    """Return a queue entry with a fixed discovery time."""
    return QueueEntry(
        url=URL(url),
        depth=depth,
        discovered_at=NOW,
        priority=priority,
        parent=URL(parent) if parent is not None else None,
    )


def an_envelope(
    destination: NodeID,
    url: str = "https://example.com/page",
    *,
    depth: int = 0,
    priority: CrawlPriority = CrawlPriority.NORMAL,
    parent: str | None = None,
    metadata: Mapping[str, str] | None = None,
) -> ForwardingEnvelope:
    """Return an envelope addressed to ``destination``."""
    return ForwardingEnvelope(
        destination_node=destination,
        entry=an_entry(url, depth=depth, priority=priority, parent=parent),
        created_at=NOW,
        metadata=metadata if metadata is not None else {},
    )


@dataclass(slots=True)
class Node:
    """One complete crawler node, wired for forwarding.

    Holds the same objects the composition root assembles, built by hand so a
    test can reach past the service into the frontier and assert what
    actually landed there.
    """

    node_id: NodeID
    port: int
    frontier: LocalFrontier
    scheduler: SchedulerService
    registry: BoundedEnvelopeRegistry
    client: ForwardingClient
    service: ForwardingService
    server: ForwardingServer

    @property
    def base_url(self) -> str:
        """Where peers should send envelopes for this node."""
        return f"http://127.0.0.1:{self.port}"

    async def queued_urls(self) -> list[str]:
        """Return every URL currently in the frontier, in dispatch order.

        Drains the frontier, so it answers "what arrived" once per call.
        """
        urls: list[str] = []
        while (entry := await self.frontier.dequeue()) is not None:
            urls.append(entry.url.value)
        return urls

    async def depth(self) -> int:
        """Return how many entries are waiting."""
        return await self.frontier.size()


def build_node(
    node_id: str,
    *,
    port: int,
    peers: Mapping[str, str] | None = None,
    frontier_max_size: int = 1_000,
    seen_envelope_capacity: int = 1_000,
    max_envelope_bytes: int = 64 * 1024,
    max_retry_attempts: int = 3,
    total_timeout_seconds: float = 5.0,
    serializer: EnvelopeSerializer | None = None,
) -> Node:
    """Assemble a node without binding its socket.

    Mirrors the composition root's wiring order; the socket is bound by
    :meth:`ForwardingServer.start`, which :func:`running_nodes` calls.
    """
    identity = NodeID(node_id)
    config = a_forwarding_config(
        port=port,
        peers=peers,
        max_envelope_bytes=max_envelope_bytes,
        seen_envelope_capacity=seen_envelope_capacity,
        max_retry_attempts=max_retry_attempts,
        total_timeout_seconds=total_timeout_seconds,
    )
    codec = serializer if serializer is not None else EnvelopeSerializer()
    frontier = LocalFrontier(FrontierConfig(max_size=frontier_max_size, aging_interval_cycles=100))
    scheduler = SchedulerService(frontier)
    registry = BoundedEnvelopeRegistry(config.seen_envelope_capacity)
    client = ForwardingClient.from_config(
        config,
        a_crawler_config(node_id),
        identity,
        serializer=codec,
        policy=RetryPolicy(
            max_attempts=max_retry_attempts,
            base_delay_seconds=0.001,
            max_delay_seconds=0.005,
            jitter=False,
        ),
    )
    service = ForwardingService(client, registry, scheduler, identity)
    server = ForwardingServer(service, config, identity, serializer=codec)
    return Node(
        node_id=identity,
        port=port,
        frontier=frontier,
        scheduler=scheduler,
        registry=registry,
        client=client,
        service=service,
        server=server,
    )


@asynccontextmanager
async def running_nodes(*nodes: Node) -> AsyncIterator[tuple[Node, ...]]:
    """Start every node's endpoint, and stop them all on the way out."""
    started: list[Node] = []
    try:
        for node in nodes:
            await node.server.start()
            started.append(node)
        yield nodes
    finally:
        for node in reversed(started):
            await node.server.aclose()
        for node in nodes:
            await node.client.aclose()


@asynccontextmanager
async def two_nodes(
    *,
    frontier_max_size: int = 1_000,
    seen_envelope_capacity: int = 1_000,
    max_envelope_bytes: int = 64 * 1024,
) -> AsyncIterator[tuple[Node, Node]]:
    """Yield two running nodes, each configured to reach the other.

    Both directions are wired because ownership does not favour a direction:
    either node may discover a URL the other owns.
    """
    ports = (reserve_port(), reserve_port())
    names = ("node-a", "node-b")
    addresses = {name: f"http://127.0.0.1:{port}" for name, port in zip(names, ports, strict=True)}
    first = build_node(
        names[0],
        port=ports[0],
        peers=addresses,
        frontier_max_size=frontier_max_size,
        seen_envelope_capacity=seen_envelope_capacity,
        max_envelope_bytes=max_envelope_bytes,
    )
    second = build_node(
        names[1],
        port=ports[1],
        peers=addresses,
        frontier_max_size=frontier_max_size,
        seen_envelope_capacity=seen_envelope_capacity,
        max_envelope_bytes=max_envelope_bytes,
    )
    async with running_nodes(first, second):
        yield first, second


def a_ring(*nodes: NodeID) -> ConsistentHashRing:
    """Return a ring holding ``nodes``."""
    ring = ConsistentHashRing()
    for node in nodes:
        ring.add_node(node)
    return ring


def a_router(node: Node, ring: ConsistentHashRing) -> RoutingService:
    """Return a router that queues locally on ``node`` and forwards elsewhere."""
    return RoutingService(
        HashRingOwnershipResolver(ring),
        node.scheduler,
        node.node_id,
        clock=lambda: NOW,
    )


@dataclass(slots=True)
class ScriptedPeer:
    """A peer that answers with a scripted sequence of statuses.

    A real HTTP server on a real socket, not a stub client: it exercises the
    same code path a healthy peer does, and only the answers differ. This is
    how a transient failure is produced without pretending anything.

    Attributes:
        statuses: Status per request, in order. Once exhausted, the last one
            repeats, so a script of ``[503]`` fails forever and ``[503, 202]``
            fails once.
        requests: Bodies received, in arrival order.
    """

    statuses: Sequence[int]
    delay_seconds: float = 0.0
    requests: list[bytes] = field(default_factory=list)
    _port: int = 0
    _runner: web.AppRunner | None = None

    @property
    def base_url(self) -> str:
        """Where a client should send envelopes."""
        return f"http://127.0.0.1:{self._port}"

    @property
    def attempts(self) -> int:
        """How many requests have arrived."""
        return len(self.requests)

    async def _handle(self, request: web.Request) -> web.Response:
        body = await request.read()
        self.requests.append(body)
        if self.delay_seconds:
            await asyncio.sleep(self.delay_seconds)
        index = min(len(self.requests) - 1, len(self.statuses) - 1)
        status = self.statuses[index]
        return web.json_response({"status": "accepted"}, status=status)

    async def start(self) -> None:
        """Bind the endpoint on an ephemeral port."""
        app = web.Application()
        app.router.add_post("/enqueue", self._handle)
        runner = web.AppRunner(app, access_log=None, shutdown_timeout=0.1)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        self._runner = runner
        self._port = int(runner.addresses[0][1])

    async def aclose(self) -> None:
        """Release the socket."""
        if self._runner is not None:
            await self._runner.cleanup()
            self._runner = None


@asynccontextmanager
async def scripted_peer(statuses: Iterable[int]) -> AsyncIterator[ScriptedPeer]:
    """Yield a running peer answering ``statuses`` in order."""
    peer = ScriptedPeer(statuses=list(statuses))
    await peer.start()
    try:
        yield peer
    finally:
        await peer.aclose()


def a_client_for(
    peer_url: str,
    *,
    node_id: str = "node-sender",
    destination: str = "node-b",
    max_retry_attempts: int = 3,
    total_timeout_seconds: float = 5.0,
    connect_timeout_seconds: float = 2.0,
) -> ForwardingClient:
    """Return a client that reaches ``destination`` at ``peer_url``."""
    config = a_forwarding_config(
        peers={destination: peer_url},
        max_retry_attempts=max_retry_attempts,
        total_timeout_seconds=total_timeout_seconds,
        connect_timeout_seconds=connect_timeout_seconds,
    )
    return ForwardingClient.from_config(
        config,
        a_crawler_config(node_id),
        NodeID(node_id),
        policy=RetryPolicy(
            max_attempts=max_retry_attempts,
            base_delay_seconds=0.001,
            max_delay_seconds=0.005,
            jitter=False,
        ),
    )
