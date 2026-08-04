"""The inbound side of cross-node forwarding.

A deliberately small HTTP server exposing exactly one endpoint,
``POST /enqueue``. It reads bytes, turns them into an envelope, and hands
that envelope to the application. It holds no crawl logic, keeps no state of
its own, and makes no decision that is not about the shape of the request.

In particular it never computes ownership. Deciding who owns a domain is the
ring's job on the *sending* side; a receiver that re-derived the answer would
give the cluster two authorities on one question, and any disagreement
between them would send work ping-ponging between nodes. The one check made
here is that the envelope names this node — a misdelivery guard, not a
verdict on ownership.

Every outcome is an HTTP status, chosen so the sender's retry policy does the
right thing without having to parse a message:

======  ====================================  ===========================
Status  Meaning                               Sender behaviour
======  ====================================  ===========================
202     Queued, or already queued             Done
400     Payload is not a valid envelope       Permanent failure
409     Addressed to a different node         Permanent failure
413     Payload exceeds the configured cap    Permanent failure
503     Frontier is full                      Retried with backoff
======  ====================================  ===========================
"""

import json
from typing import Any, Final, final

from aiohttp import web

from crawler.application.services import ForwardingService
from crawler.application.services.forwarding_service import MISDIRECTED_STATUS
from crawler.core.config import ForwardingConfig
from crawler.core.events import EnvelopeRejected
from crawler.core.exceptions import (
    EnvelopeFormatError,
    EnvelopeRejectedError,
    FrontierFullError,
    ValidationError,
)
from crawler.core.logging import get_logger
from crawler.core.models import ForwardingEnvelope
from crawler.core.value_objects import NodeID
from crawler.infrastructure.network.client import SOURCE_NODE_HEADER
from crawler.infrastructure.network.peers import ENQUEUE_PATH
from crawler.infrastructure.network.serialization import CONTENT_TYPE, EnvelopeSerializer

_logger = get_logger(__name__)

#: Accepted rather than Created or OK: the node has taken responsibility for
#: the URL, but it has not crawled it. The work is queued, and 202 is the
#: status that says exactly that.
ACCEPTED_STATUS: Final = 202

_BAD_REQUEST_STATUS: Final = 400
_TOO_LARGE_STATUS: Final = 413
_UNAVAILABLE_STATUS: Final = 503

#: How long ``aclose`` waits for in-flight requests before dropping them.
_SHUTDOWN_TIMEOUT_SECONDS: Final = 2.0


@final
class ForwardingServer:
    """Accepts envelopes from peer nodes and admits them locally.

    Owns its own :class:`aiohttp.web.AppRunner`, created on :meth:`start` and
    released on :meth:`aclose`. There is no module-level application and no
    global state, so two servers can run in one process — which is exactly
    what the two-node tests do.
    """

    __slots__ = ("_config", "_local_node_id", "_runner", "_serializer", "_service", "_site")

    def __init__(
        self,
        service: ForwardingService,
        config: ForwardingConfig,
        local_node_id: NodeID,
        *,
        serializer: EnvelopeSerializer | None = None,
    ) -> None:
        """Initialise the server.

        Args:
            service: Application service that admits arriving envelopes.
            config: Bind address and the request body cap.
            local_node_id: This node's identity, reported in the log.
            serializer: Wire codec. Defaults to the standard one; injectable
                so a test can pin decoding behaviour.
        """
        self._service = service
        self._config = config
        self._local_node_id = local_node_id
        self._serializer = serializer if serializer is not None else EnvelopeSerializer()
        self._runner: web.AppRunner | None = None
        self._site: web.TCPSite | None = None

    def build_application(self) -> web.Application:
        """Return the application serving the enqueue endpoint.

        Exposed separately from :meth:`start` so the routing table can be
        inspected, and so the handler can be exercised without binding a
        socket when that is all a caller needs.
        """
        # client_max_size makes aiohttp refuse an oversized body while it is
        # still arriving, rather than buffering it first and rejecting after.
        app = web.Application(client_max_size=self._config.max_envelope_bytes)
        app.router.add_post(ENQUEUE_PATH, self._handle_enqueue)
        return app

    async def start(self) -> None:
        """Bind the endpoint and begin accepting envelopes.

        Raises:
            RuntimeError: If the server is already running. Starting twice is
                a wiring bug, and the second bind would otherwise fail with a
                socket error that says nothing about the cause.
        """
        if self._runner is not None:
            raise RuntimeError("forwarding server is already running")
        runner = web.AppRunner(
            self.build_application(),
            access_log=None,
            shutdown_timeout=_SHUTDOWN_TIMEOUT_SECONDS,
        )
        await runner.setup()
        site = web.TCPSite(runner, self._config.listen_host, self._config.listen_port)
        await site.start()
        self._runner = runner
        self._site = site
        _logger.info(
            "forwarding server listening",
            extra={
                "node_id": self._local_node_id.value,
                "host": self._config.listen_host,
                "port": self.port,
                "path": ENQUEUE_PATH,
                "max_envelope_bytes": self._config.max_envelope_bytes,
            },
        )

    async def aclose(self) -> None:
        """Stop accepting envelopes and release the socket.

        Idempotent, so shutdown paths may call it unconditionally. In-flight
        requests are given a bounded moment to finish: a sender mid-retry
        should get its acknowledgement rather than a reset it would answer
        with another attempt.
        """
        if self._runner is None:
            return
        runner, self._runner, self._site = self._runner, None, None
        await runner.cleanup()
        _logger.info(
            "forwarding server stopped",
            extra={"node_id": self._local_node_id.value},
        )

    @property
    def running(self) -> bool:
        """Whether the endpoint is currently bound."""
        return self._runner is not None

    @property
    def port(self) -> int:
        """The bound port.

        Resolved from the listening socket rather than from configuration,
        so it reports the real port when ``listen_port`` is ``0``.

        Raises:
            RuntimeError: If the server is not running.
        """
        if self._runner is None or not self._runner.addresses:
            raise RuntimeError("forwarding server is not running")
        address = self._runner.addresses[0]
        return int(address[1])

    @property
    def base_url(self) -> str:
        """The base URL peers should be configured with.

        Raises:
            RuntimeError: If the server is not running.
        """
        return f"http://{self._config.listen_host}:{self.port}"

    async def _handle_enqueue(self, request: web.Request) -> web.Response:
        """Admit one envelope, answering with the outcome as a status."""
        try:
            payload = await request.read()
        except web.HTTPRequestEntityTooLarge:
            return self._reject(
                None,
                f"payload exceeds {self._config.max_envelope_bytes} bytes",
                _TOO_LARGE_STATUS,
                request.content_length or 0,
            )

        try:
            envelope = self._serializer.decode(payload)
        except EnvelopeFormatError as error:
            return self._reject(None, error.message, _BAD_REQUEST_STATUS, len(payload))

        source = _source_node(request)
        try:
            newly_queued = await self._service.accept(
                envelope, source_node=source, payload_bytes=len(payload)
            )
        except EnvelopeRejectedError as error:
            # The service has already logged the rejection with its full
            # context; the status is all that is added here.
            return _json_response(
                {"status": "rejected", "reason": error.message},
                MISDIRECTED_STATUS,
                envelope,
            )
        except FrontierFullError as error:
            # Backpressure, not failure: the node is healthy and simply full.
            # 503 puts it in the sender's retryable set, so the envelope waits
            # in the sender's memory instead of being dropped in ours.
            return self._reject(envelope, error.message, _UNAVAILABLE_STATUS, len(payload))

        return _json_response(
            {"status": "accepted" if newly_queued else "duplicate"},
            ACCEPTED_STATUS,
            envelope,
        )

    def _reject(
        self,
        envelope: ForwardingEnvelope | None,
        reason: str,
        status: int,
        payload_bytes: int,
    ) -> web.Response:
        """Record a refusal the service never saw, and answer with it."""
        event = EnvelopeRejected(
            reason=reason,
            status_code=status,
            payload_bytes=payload_bytes,
            envelope_id=envelope.envelope_id if envelope is not None else None,
            url=envelope.url if envelope is not None else None,
        )
        _logger.warning(
            "envelope rejected",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "envelope_id": str(envelope.envelope_id) if envelope is not None else None,
                "url": envelope.url.value if envelope is not None else None,
                "node_id": self._local_node_id.value,
                "reason": reason,
                "status": status,
                "bytes": payload_bytes,
            },
        )
        return _json_response({"status": "rejected", "reason": reason}, status, envelope)

    async def __aenter__(self) -> "ForwardingServer":
        await self.start()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    def __repr__(self) -> str:
        where = f"{self._config.listen_host}:{self._config.listen_port}"
        return f"ForwardingServer(node={self._local_node_id.value}, bind={where})"


def _source_node(request: web.Request) -> NodeID | None:
    """Return the sending node named in the request headers, if valid.

    Advisory metadata: an absent or malformed value is simply not reported,
    because nothing is decided on it and a bad header must not cost a
    delivery.
    """
    raw = request.headers.get(SOURCE_NODE_HEADER)
    if not raw:
        return None
    try:
        return NodeID(raw)
    except ValidationError:
        return None


def _json_response(
    payload: dict[str, Any], status: int, envelope: ForwardingEnvelope | None
) -> web.Response:
    """Return ``payload`` as JSON, stamped with the envelope id when known."""
    body = dict(payload)
    if envelope is not None:
        body["envelope_id"] = str(envelope.envelope_id)
    return web.Response(
        body=json.dumps(body, separators=(",", ":"), sort_keys=True).encode("utf-8"),
        status=status,
        content_type=CONTENT_TYPE,
    )
