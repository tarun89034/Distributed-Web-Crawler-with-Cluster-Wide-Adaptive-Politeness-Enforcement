"""Forwarding ports: moving envelopes between nodes, and not moving them twice.

The application layer knows that a URL belongs elsewhere and that something
carries it there. It does not know that the something speaks HTTP. Both
protocols here are deliberately silent about transport: an implementation
could POST JSON, publish to a queue, or hand the envelope to another object
in the same process, and nothing above infrastructure would change.
"""

from typing import Protocol

from crawler.core.models import ForwardingEnvelope, ForwardingResult
from crawler.core.value_objects import EnvelopeID


class ForwardingTransport(Protocol):
    """Carries an envelope to the node that owns its URL."""

    async def send(self, envelope: ForwardingEnvelope) -> ForwardingResult:
        """Deliver ``envelope`` to ``envelope.destination_node``.

        The transport reads the destination as an address. It does not
        resolve ownership, consult a ring, or second-guess the router: by the
        time an envelope exists the ownership question has been answered, and
        answering it twice in two places is how two answers start to differ.

        Returns:
            A :class:`ForwardingResult` once the destination has acknowledged
            the envelope — the acknowledgement itself, carrying nothing about
            how it was obtained. Implementations keep their own record of the
            exchange; only this crosses the port. A result whose ``duplicate``
            flag is set is still a success — the receiver already held this
            envelope, so the work is queued exactly once.

        Raises:
            EnvelopeRejectedError: If the destination refused the envelope
                permanently. Never retried.
            ForwardingUnavailableError: If the destination could not be
                reached within the configured attempt budget.
            ForwardingError: If no address is configured for the destination.
        """
        ...


class EnvelopeRegistry(Protocol):
    """Remembers which envelopes have already been admitted.

    Synchronous, unlike the repository ports, because it is deliberately not
    I/O: transport idempotency is a per-node, in-memory concern that must not
    put a network round trip in front of every arriving envelope. See
    ``docs/Architecture.md`` for why a bounded local cache is sufficient here
    and why this is not the crawl-level deduplication the Bloom filter
    provides.
    """

    def register(self, envelope_id: EnvelopeID) -> bool:
        """Record ``envelope_id`` and return whether it was newly seen.

        Checking and recording are one operation on purpose. Split into a
        query and an update, two envelopes arriving concurrently could both
        observe "not seen" before either recorded itself, which is precisely
        the double-enqueue this exists to prevent.

        Returns:
            ``True`` if this is the first time the identifier has been seen,
            ``False`` if it has already been recorded.
        """
        ...

    def forget(self, envelope_id: EnvelopeID) -> None:
        """Drop ``envelope_id``, so a redelivery counts as new again.

        The counterpart to :meth:`register` for an admission that did not
        complete. Recording an identifier is a claim that this node took
        responsibility for the envelope; if it then could not, the claim has
        to be withdrawn, or the sender's retry would be acknowledged as a
        duplicate and the URL would be lost between the two.

        Idempotent: forgetting an identifier that is not held is a no-op.
        """
        ...

    @property
    def size(self) -> int:
        """How many identifiers are currently retained."""
        ...
