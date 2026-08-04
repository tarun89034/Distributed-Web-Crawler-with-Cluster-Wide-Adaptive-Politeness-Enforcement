"""The outbound side of cross-node forwarding.

Implements the :class:`~crawler.core.interfaces.ForwardingTransport` port
over HTTP. It takes an envelope, finds the address of the node named on it,
and POSTs it there. It does not decide where the envelope should go: that
decision arrived with the envelope and re-deriving it here would create a
second ownership answer that can only ever disagree with the first.
"""

import json
import time
from typing import Any, Final, Self, final

import aiohttp

from crawler.core.config import CrawlerConfig, ForwardingConfig
from crawler.core.events import EnvelopeRetried
from crawler.core.exceptions import ForwardingError
from crawler.core.logging import get_logger
from crawler.core.models import ForwardingEnvelope, ForwardingResult
from crawler.core.value_objects import NodeID
from crawler.infrastructure.http.session import HttpSessionProvider
from crawler.infrastructure.network.errors import error_for_status, translate
from crawler.infrastructure.network.peers import PeerDirectory
from crawler.infrastructure.network.receipt import ForwardingReceipt
from crawler.infrastructure.network.retry import run_with_transport_retry
from crawler.infrastructure.network.serialization import CONTENT_TYPE, EnvelopeSerializer
from crawler.infrastructure.persistence.retry import RetryPolicy

_logger = get_logger(__name__)

#: Header naming the sending node. Transport metadata, not payload: the
#: receiver logs it and decides nothing on it, so it stays out of the
#: envelope where a forged value could influence behaviour.
SOURCE_NODE_HEADER: Final = "X-Crawler-Source-Node"

#: Acknowledgement bodies are a status word and an id. Anything larger is
#: read no further — a peer is not permitted to make the sender allocate.
_MAX_ACK_BYTES: Final = 4096

#: Body excerpt kept for the error message when a peer refuses an envelope.
_MAX_DETAIL_CHARS: Final = 200

#: Ack field values. ``duplicate`` is a success: the work is queued exactly
#: once, which is what the sender wanted.
_STATUS_DUPLICATE: Final = "duplicate"


@final
class ForwardingClient:
    """Sends envelopes to peer nodes over HTTP.

    One :class:`aiohttp.ClientSession` is shared across every peer, so the
    connections to a busy neighbour are pooled and reused rather than
    renegotiated per envelope. Forwarding is exactly the workload pooling
    exists for: repeated small requests to a fixed, small set of hosts.

    All ``aiohttp`` exceptions and all HTTP statuses are translated here.
    Nothing above infrastructure sees either.
    """

    __slots__ = (
        "_local_node_id",
        "_owns_provider",
        "_peers",
        "_policy",
        "_provider",
        "_serializer",
    )

    def __init__(
        self,
        provider: HttpSessionProvider,
        peers: PeerDirectory,
        serializer: EnvelopeSerializer,
        policy: RetryPolicy,
        local_node_id: NodeID,
        *,
        owns_provider: bool = True,
    ) -> None:
        """Initialise the client.

        Args:
            provider: Owner of the shared client session.
            peers: Resolves a destination node to its enqueue endpoint.
            serializer: Encodes envelopes for the wire.
            policy: Attempt and backoff bounds for transient failures.
            local_node_id: This node's identity, announced to peers.
            owns_provider: Whether :meth:`aclose` should close ``provider``.
                ``False`` when the caller manages the session's lifetime.
        """
        self._provider = provider
        self._peers = peers
        self._serializer = serializer
        self._policy = policy
        self._local_node_id = local_node_id
        self._owns_provider = owns_provider

    @classmethod
    def from_config(
        cls,
        config: ForwardingConfig,
        crawler: CrawlerConfig,
        local_node_id: NodeID,
        *,
        serializer: EnvelopeSerializer | None = None,
        policy: RetryPolicy | None = None,
    ) -> Self:
        """Build a client with its own connection pool, sized by config.

        Construction performs no I/O — the session connects lazily on the
        first envelope — so building the object graph never blocks on a peer
        that has not started yet.

        Args:
            config: Pool sizing, timeouts, peers, and retry bounds.
            crawler: Node identity settings; supplies the User-Agent.
            local_node_id: This node's identity, announced to peers.
            serializer: Wire codec, so a process shares one instance.
            policy: Retry bounds, overriding those in ``config``. Injectable
                chiefly so tests can disable jitter and assert an exact
                attempt sequence rather than a distribution.
        """
        connector = aiohttp.TCPConnector(
            limit=config.max_connections,
            limit_per_host=config.max_connections_per_host,
        )
        timeout = aiohttp.ClientTimeout(
            total=config.total_timeout_seconds,
            connect=config.connect_timeout_seconds,
        )
        session = aiohttp.ClientSession(
            connector=connector,
            timeout=timeout,
            headers={
                "User-Agent": crawler.user_agent,
                "Content-Type": CONTENT_TYPE,
                "Accept": CONTENT_TYPE,
                SOURCE_NODE_HEADER: local_node_id.value,
            },
            # A status is the acknowledgement; the client decides what each
            # one means. aiohttp must not pre-empt that by raising.
            raise_for_status=False,
        )
        _logger.info(
            "forwarding client created",
            extra={
                "node_id": local_node_id.value,
                "peers": sorted(config.peers),
                "max_connections": config.max_connections,
                "total_timeout_seconds": config.total_timeout_seconds,
                "max_retry_attempts": config.max_retry_attempts,
            },
        )
        return cls(
            HttpSessionProvider(session),
            PeerDirectory.from_config(config.peers),
            serializer if serializer is not None else EnvelopeSerializer(),
            policy
            if policy is not None
            else RetryPolicy(
                max_attempts=config.max_retry_attempts,
                base_delay_seconds=config.retry_base_delay_seconds,
                max_delay_seconds=config.retry_max_delay_seconds,
            ),
            local_node_id,
        )

    async def send(self, envelope: ForwardingEnvelope) -> ForwardingResult:
        """Deliver ``envelope`` to the node named on it.

        The full record of the exchange is assembled as a
        :class:`ForwardingReceipt` and stays here, in the log line that names
        the delivery. What is returned is the acknowledgement alone, which is
        all the ``ForwardingTransport`` port promises and all a caller can
        act on.

        Raises:
            ForwardingError: If no address is configured for the destination.
            EnvelopeFormatError: If the envelope cannot be encoded.
            EnvelopeRejectedError: If the destination refused it permanently.
            ForwardingUnavailableError: If every attempt failed transiently.
        """
        node = envelope.destination_node
        # Both of these fail permanently and identically on every attempt, so
        # they are resolved once, outside the retry loop.
        endpoint = self._peers.endpoint_for(node)
        payload = self._serializer.encode(envelope)

        attempts = 0

        async def attempt() -> bool:
            nonlocal attempts
            attempts += 1
            return await self._post(endpoint, payload, node)

        # Monotonic, so a wall-clock adjustment mid-forward cannot produce a
        # negative latency.
        start = time.perf_counter()
        duplicate = await run_with_transport_retry(
            f"forwarding envelope to node {node.value}",
            attempt,
            self._policy,
            on_retry=lambda number, delay, error: self._log_retry(envelope, number, delay, error),
        )
        elapsed = time.perf_counter() - start

        receipt = ForwardingReceipt(
            envelope_id=envelope.envelope_id,
            destination_node=node,
            duplicate=duplicate,
            attempts=attempts,
            latency_seconds=elapsed,
            payload_bytes=len(payload),
        )
        _logger.debug(
            "envelope acknowledged",
            extra={
                "envelope_id": str(receipt.envelope_id),
                "destination_node": receipt.destination_node.value,
                "url": envelope.url.value,
                "duplicate": receipt.duplicate,
                "attempts": receipt.attempts,
                "latency_ms": round(receipt.latency_seconds * 1000, 2),
                "bytes": receipt.payload_bytes,
            },
        )
        return receipt.to_result()

    async def _post(self, endpoint: str, payload: bytes, node: NodeID) -> bool:
        """Make one attempt, returning whether the peer called it a duplicate.

        Raises:
            ForwardingUnavailableError: On a transient failure or status.
            EnvelopeRejectedError: On a permanent refusal.
        """
        session = self._provider.session
        try:
            async with session.post(
                endpoint,
                data=payload,
                # A redirect on an enqueue endpoint is a misconfiguration,
                # not a route. Following one could deliver work to a node
                # that was never asked to own it.
                allow_redirects=False,
            ) as response:
                body = await response.content.read(_MAX_ACK_BYTES)
                if 200 <= response.status < 300:
                    return _is_duplicate(body)
                raise error_for_status(response.status, node.value, _detail(body))
        except TimeoutError as error:
            raise translate(error, node.value) from error
        except aiohttp.ClientError as error:
            raise translate(error, node.value) from error

    def _log_retry(
        self,
        envelope: ForwardingEnvelope,
        attempt: int,
        delay: float,
        error: ForwardingError,
    ) -> None:
        """Record that an envelope will be sent again after a delay.

        At WARNING and inside the adapter, matching how the Redis layer
        reports its retries: a retry is an operational signal, and the
        service above should not have to narrate a failure it did not see.
        """
        event = EnvelopeRetried(
            envelope_id=envelope.envelope_id,
            destination_node=envelope.destination_node,
            attempt=attempt,
            max_attempts=self._policy.max_attempts,
            delay_seconds=delay,
            reason=error.message,
        )
        _logger.warning(
            "transient forwarding failure; retrying",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "envelope_id": str(envelope.envelope_id),
                "destination_node": envelope.destination_node.value,
                "url": envelope.url.value,
                "attempt": attempt,
                "max_attempts": self._policy.max_attempts,
                "delay_seconds": round(delay, 4),
                "reason": error.message,
            },
        )

    @property
    def peers(self) -> PeerDirectory:
        """The peer addresses this client can reach."""
        return self._peers

    async def aclose(self) -> None:
        """Close the session and release pooled connections.

        Idempotent, so shutdown paths may call it unconditionally.
        """
        if self._owns_provider:
            await self._provider.aclose()

    async def __aenter__(self) -> "ForwardingClient":
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    def __repr__(self) -> str:
        return (
            f"ForwardingClient(node={self._local_node_id.value}, "
            f"peers={self._peers.size}, max_attempts={self._policy.max_attempts})"
        )


def _is_duplicate(body: bytes) -> bool:
    """Return whether an acknowledgement reports the envelope as a duplicate.

    Deliberately lenient. The status code *is* the acknowledgement; the body
    only says which kind. A peer that answered 2xx has taken responsibility
    for the envelope, so an unreadable body must not turn a delivery into a
    failure and provoke a pointless re-send.
    """
    try:
        decoded: Any = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return False
    return isinstance(decoded, dict) and decoded.get("status") == _STATUS_DUPLICATE


def _detail(body: bytes) -> str:
    """Return a short, printable excerpt of a refusal body."""
    text = body.decode("utf-8", errors="replace").strip()
    if len(text) > _MAX_DETAIL_CHARS:
        return f"{text[:_MAX_DETAIL_CHARS]}…"
    return text or "no detail"
