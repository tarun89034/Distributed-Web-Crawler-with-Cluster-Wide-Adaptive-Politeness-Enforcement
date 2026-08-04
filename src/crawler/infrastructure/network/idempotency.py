"""Transport idempotency: not enqueuing the same envelope twice.

The problem is narrow and worth stating precisely. A sender times out. It
cannot tell whether the envelope never arrived or arrived and the
acknowledgement was lost, and those two cases want opposite responses. It
retries, because the first case is more likely and the second is survivable —
*if* the receiver recognises the redelivery.

So the receiver keeps a bounded set of envelope ids it has already admitted.
An envelope whose id is in the set is acknowledged without being queued
again.

**Why a bounded in-memory cache is sufficient here.** The window that has to
be covered is the sender's retry budget: a few attempts spread over at most a
few seconds of backoff. Anything older than that can be forgotten, because
nothing will redeliver it. That makes the memory requirement a function of
*throughput over seconds*, not of crawl size — the default of 10,000 ids
covers seconds of forwarding at any rate this crawler reaches, and a
duplicate that somehow arrives after eviction is enqueued again, costing one
redundant fetch rather than corrupting anything.

**Why this is not the Bloom filter.** They answer different questions on
different keys with different consequences:

===============  ==============================  ============================
                 This registry                   Crawl deduplication (later)
===============  ==============================  ============================
Key              Envelope id (a transmission)    URL (a page)
Question         "did I already admit this        "has this page ever been
                 exact delivery?"                 crawled by anyone?"
Scope            One node, seconds                Whole cluster, forever
Storage          Bounded memory, lossy by         Shared, sized for the
                 design                           whole crawl
False positive   Would drop real work, so         Accepted by design at a
                 exact matching is required       tuned rate
===============  ==============================  ============================

Collapsing the two would be wrong in both directions. A Bloom filter's false
positives are harmless for a URL already seen but would silently discard a
distinct piece of forwarded work; and routing every arriving envelope through
a shared store would put a network round trip in front of a check that exists
to make the network safe.

Two independent discoveries of the same URL are therefore *two* envelopes
with two ids, and both are admitted here. Recognising that they are the same
page is the Bloom filter's job, at its own layer.
"""

from collections import OrderedDict
from typing import final

from crawler.core.exceptions import ConfigurationError
from crawler.core.value_objects import EnvelopeID


@final
class BoundedEnvelopeRegistry:
    """A bounded, least-recently-seen cache of admitted envelope ids.

    Implements the :class:`~crawler.core.interfaces.EnvelopeRegistry` port.
    Synchronous and in-process: the whole point is to answer without leaving
    the machine.

    Not thread-safe, and it does not need to be — like the rest of the
    crawler it is driven from a single asyncio event loop, and
    :meth:`register` contains no ``await``, so no other task can interleave
    between the membership check and the insert.
    """

    __slots__ = ("_capacity", "_seen")

    def __init__(self, capacity: int) -> None:
        """Initialise the registry.

        Args:
            capacity: How many identifiers to retain. The oldest is evicted
                once the limit is reached.

        Raises:
            ConfigurationError: If ``capacity`` is not positive. A zero-sized
                registry would silently disable duplicate suppression, which
                is worse than refusing to start.
        """
        if capacity < 1:
            raise ConfigurationError(f"envelope registry capacity must be >= 1, got {capacity}")
        self._capacity = capacity
        self._seen: OrderedDict[EnvelopeID, None] = OrderedDict()

    def register(self, envelope_id: EnvelopeID) -> bool:
        """Record ``envelope_id`` and return whether it was newly seen.

        A repeat sighting refreshes the entry's recency rather than leaving
        it to age out. A sender still retrying an envelope is the strongest
        evidence that this is exactly the id worth remembering, so eviction
        must not target it while the retries are in flight.
        """
        if envelope_id in self._seen:
            self._seen.move_to_end(envelope_id)
            return False
        self._seen[envelope_id] = None
        if len(self._seen) > self._capacity:
            self._seen.popitem(last=False)
        return True

    def forget(self, envelope_id: EnvelopeID) -> None:
        """Drop ``envelope_id``, so a redelivery counts as new again.

        Used when an admission fails after the identifier was recorded.
        Idempotent, so a caller unwinding an error need not check first.
        """
        self._seen.pop(envelope_id, None)

    def seen(self, envelope_id: EnvelopeID) -> bool:
        """Return whether ``envelope_id`` is currently retained.

        A pure query, for tests and status surfaces. Admission always goes
        through :meth:`register`, which checks and records as one step.
        """
        return envelope_id in self._seen

    def clear(self) -> None:
        """Forget every retained identifier."""
        self._seen.clear()

    @property
    def size(self) -> int:
        """How many identifiers are currently retained."""
        return len(self._seen)

    @property
    def capacity(self) -> int:
        """The configured retention limit."""
        return self._capacity

    def __repr__(self) -> str:
        return f"BoundedEnvelopeRegistry(size={self.size}, capacity={self._capacity})"
