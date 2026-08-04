"""The transport's own record of a completed exchange.

:class:`ForwardingReceipt` is what the client observed;
:class:`~crawler.core.models.ForwardingResult` is what it reports. The two
are separate because they answer to different audiences.

A receipt is written for the transport itself and for whoever is reading its
logs during an incident: it retains the envelope id, so a line in the client's
log can be tied to one specific delivery among thousands in flight. A result
is written for the application, which already holds the envelope and would
gain nothing from a second copy of its identity — only a second place for it
to disagree.

Keeping the receipt here rather than in ``core`` is what stops the
acknowledgement contract from growing transport-shaped fields. Anything an
HTTP transport wants to remember about an exchange — a status code, a
response header, which peer address answered — belongs on the receipt, and
adding it costs nothing above infrastructure because the port never sees it.
"""

from dataclasses import dataclass

from crawler.core.models import ForwardingResult
from crawler.core.value_objects import EnvelopeID, NodeID


@dataclass(frozen=True, slots=True, kw_only=True)
class ForwardingReceipt:
    """One completed delivery, as the client saw it.

    A receipt exists only when the destination acknowledged the envelope.
    Every other outcome raises, so holding one is proof of delivery rather
    than something to inspect for success — which is why :meth:`to_result`
    reports ``accepted=True`` unconditionally rather than from a field that
    could never be ``False``.

    Attributes:
        envelope_id: The envelope that was delivered. Kept here and dropped
            from the result: the transport needs it to identify a delivery in
            its own logs, and the application already has it.
        destination_node: The node that acknowledged it.
        duplicate: Whether the receiver recognised the envelope as one it had
            already enqueued.
        attempts: Transport attempts made, including the successful one.
        latency_seconds: Wall time from the first attempt to the
            acknowledgement, so retries and backoff are included.
        payload_bytes: Size of the serialised envelope on the wire.
    """

    envelope_id: EnvelopeID
    destination_node: NodeID
    duplicate: bool = False
    attempts: int = 1
    latency_seconds: float = 0.0
    payload_bytes: int = 0

    def to_result(self) -> ForwardingResult:
        """Return the acknowledgement this receipt reports across the port."""
        return ForwardingResult(
            accepted=True,
            destination_node=self.destination_node,
            duplicate=self.duplicate,
            attempts=self.attempts,
            latency_seconds=self.latency_seconds,
            payload_bytes=self.payload_bytes,
        )
