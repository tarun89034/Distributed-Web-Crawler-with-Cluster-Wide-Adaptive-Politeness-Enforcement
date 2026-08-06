"""The :class:`RoutingService`."""

from collections.abc import Callable, Mapping
from datetime import UTC, datetime

from crawler.application.services.scheduler_service import SchedulerService
from crawler.core.domain import CrawlPriority
from crawler.core.events import DomainEvent, URLForwardPrepared
from crawler.core.interfaces import EventPublisher, OwnershipResolver
from crawler.core.logging import get_logger
from crawler.core.models import ForwardingEnvelope, QueueEntry
from crawler.core.normalization import normalize_url
from crawler.core.value_objects import URL, NodeID

_logger = get_logger(__name__)

type Clock = Callable[[], datetime]


def _utc_now() -> datetime:
    return datetime.now(UTC)


class RoutingService:
    """Sends every discovered URL to the node that owns it.

    A URL is normalised, its owner resolved from the local ring, and then
    one of two things happens: it is queued on this node, or it is packaged
    as a :class:`ForwardingEnvelope` addressed to its owner.

    Preparing an envelope rather than sending one keeps routing decisions
    testable without a network and lets the transport be chosen later
    without revisiting this logic. Nothing here opens a connection.
    """

    def __init__(
        self,
        resolver: OwnershipResolver,
        scheduler: SchedulerService,
        local_node_id: NodeID,
        *,
        clock: Clock | None = None,
        events: EventPublisher | None = None,
    ) -> None:
        """Initialise the router.

        Args:
            resolver: Answers which node owns a domain, computed locally.
            scheduler: Receives URLs this node owns.
            local_node_id: Identity of this node, compared against the
                resolved owner to decide local versus remote.
            clock: Source of discovery timestamps; injectable for tests.
            events: Where this service's events are published, or ``None``
                to leave them as log records only.
        """
        self._resolver = resolver
        self._scheduler = scheduler
        self._local_node_id = local_node_id
        self._clock = clock if clock is not None else _utc_now
        self._events = events

    def _publish(self, event: DomainEvent) -> None:
        """Publish ``event``, if anything is listening."""
        if self._events is not None:
            self._events.publish(event)

    @property
    def local_node_id(self) -> NodeID:
        """Identity of the node this router runs on."""
        return self._local_node_id

    async def route(
        self,
        url: URL,
        *,
        depth: int = 0,
        priority: CrawlPriority = CrawlPriority.NORMAL,
        parent: URL | None = None,
        metadata: Mapping[str, str] | None = None,
    ) -> ForwardingEnvelope | None:
        """Route ``url`` to its owner.

        Args:
            url: The discovered URL. Normalised before anything else, so
                ownership is decided on the canonical form and two spellings
                of one address can never land on different nodes.
            depth: Link distance from the seed that found it.
            priority: Scheduling priority to carry.
            parent: The URL this one was discovered on.
            metadata: Annotations for the transport layer, used only when
                the URL is forwarded.

        Returns:
            ``None`` when the URL belongs to this node and has been queued
            locally, or the :class:`ForwardingEnvelope` prepared for its
            owner. The envelope is *not* transmitted.

        Raises:
            HashRingError: If no nodes are registered, so ownership cannot
                be resolved.
            FrontierFullError: If the URL is local and the frontier is full.
            ValidationError: If ``url`` cannot be normalised.
        """
        canonical = normalize_url(url)
        owner = self._resolver.resolve(canonical.domain)
        discovered_at = self._clock()
        entry = QueueEntry(
            url=canonical,
            depth=depth,
            discovered_at=discovered_at,
            priority=priority,
            parent=parent,
        )

        if owner == self._local_node_id:
            await self._scheduler.submit(entry)
            return None

        # The envelope's identity and creation time come from here rather
        # than from the transport: they belong to the decision to forward,
        # and a retry must re-send this same envelope rather than mint a new
        # one the receiver would treat as different work.
        envelope = ForwardingEnvelope(
            destination_node=owner,
            entry=entry,
            created_at=discovered_at,
            metadata=metadata if metadata is not None else {},
        )
        event = URLForwardPrepared(url=canonical, destination_node=owner, priority=priority)
        self._publish(event)
        _logger.info(
            "url forward prepared",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "url": canonical.value,
                "destination_node": owner.value,
                "priority": priority.name,
                "depth": depth,
            },
        )
        return envelope

    def owns(self, url: URL) -> bool:
        """Return whether this node owns ``url`` once normalised.

        Raises:
            HashRingError: If no nodes are registered.
            ValidationError: If ``url`` cannot be normalised.
        """
        return self._resolver.resolve(normalize_url(url).domain) == self._local_node_id
