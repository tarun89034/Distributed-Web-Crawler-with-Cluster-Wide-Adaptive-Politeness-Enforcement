"""The :class:`ForwardingEnvelope` model."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from types import MappingProxyType

from crawler.core.domain import CrawlPriority
from crawler.core.models.frontier import QueueEntry
from crawler.core.value_objects import URL, NodeID


@dataclass(frozen=True, slots=True, kw_only=True)
class ForwardingEnvelope:
    """A URL destined for another node, prepared but not yet transmitted.

    Routing and transport are deliberately separate. This milestone decides
    *that* a URL belongs elsewhere and packages it; the networking milestone
    decides *how* it travels. An envelope is therefore a plain immutable
    value with no transport concerns attached — no socket, no serialisation,
    no retry state.

    The payload is the :class:`QueueEntry` itself rather than a flattened
    copy of its fields. That keeps the envelope lossless — the receiving node
    can enqueue it directly, with depth, parent, and discovery time intact —
    and avoids a second model that would have to be kept in step with
    ``QueueEntry``. ``url`` and ``priority`` are exposed as properties for
    callers that only need those.

    Attributes:
        destination_node: The node that owns the URL and should crawl it.
        entry: The work item, ready to be enqueued on arrival.
        metadata: Free-form annotations for the transport layer — a trace id,
            the forwarding node's name. Never load-bearing for crawl
            behaviour; anything the receiver must act on belongs in ``entry``.
    """

    destination_node: NodeID
    entry: QueueEntry
    metadata: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(self, "metadata", MappingProxyType(dict(self.metadata)))

    @property
    def url(self) -> URL:
        """The URL being forwarded."""
        return self.entry.url

    @property
    def priority(self) -> CrawlPriority:
        """The scheduling priority the URL carries to its destination."""
        return self.entry.priority
