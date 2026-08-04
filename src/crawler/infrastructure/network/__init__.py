"""Cross-node networking adapters.

Everything that knows a crawler node talks to other crawler nodes over HTTP
lives here and nowhere else. The application layer forwards through the
:class:`~crawler.core.interfaces.ForwardingTransport` port and never learns
which protocol carried the envelope.

The package has four parts: a codec (:mod:`serialization`), an outbound
client (:mod:`client`), an inbound server (:mod:`server`), and the two small
pieces of local state the transport needs — where the peers are
(:mod:`peers`) and which envelopes have already been admitted
(:mod:`idempotency`).
"""

from crawler.infrastructure.network.client import SOURCE_NODE_HEADER, ForwardingClient
from crawler.infrastructure.network.errors import (
    NON_RETRYABLE_STATUSES,
    RETRYABLE_STATUSES,
    error_for_status,
    is_transient,
    translate,
)
from crawler.infrastructure.network.idempotency import BoundedEnvelopeRegistry
from crawler.infrastructure.network.peers import ENQUEUE_PATH, PeerDirectory
from crawler.infrastructure.network.receipt import ForwardingReceipt
from crawler.infrastructure.network.retry import run_with_transport_retry
from crawler.infrastructure.network.serialization import (
    CONTENT_TYPE,
    ENVELOPE_SCHEMA_VERSION,
    EnvelopeSerializer,
)
from crawler.infrastructure.network.server import ACCEPTED_STATUS, ForwardingServer

__all__ = [
    "ACCEPTED_STATUS",
    "CONTENT_TYPE",
    "ENQUEUE_PATH",
    "ENVELOPE_SCHEMA_VERSION",
    "NON_RETRYABLE_STATUSES",
    "RETRYABLE_STATUSES",
    "SOURCE_NODE_HEADER",
    "BoundedEnvelopeRegistry",
    "EnvelopeSerializer",
    "ForwardingClient",
    "ForwardingReceipt",
    "ForwardingServer",
    "PeerDirectory",
    "error_for_status",
    "is_transient",
    "run_with_transport_retry",
    "translate",
]
