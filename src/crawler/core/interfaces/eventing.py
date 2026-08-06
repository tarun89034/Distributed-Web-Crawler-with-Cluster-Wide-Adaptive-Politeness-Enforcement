"""Eventing ports: publishing domain events, and receiving them.

Three protocols, splitting the dispatcher's two audiences apart.

A *publisher* — an application service in the middle of doing its job — needs
exactly one capability: hand over a fact and carry on. It must not know who is
listening, how delivery is timed, or whether anyone is listening at all.
:class:`EventPublisher` is that single method, and it is the only one of these
protocols the application layer is allowed to name.

A *subscriber* is the other end: a component that wants to observe the stream.
:class:`EventSubscriber` is what it implements, and :class:`EventDispatcher`
is the full capability — publish plus subscription management — that the
composition root wires the two together through. Registration is a wiring
decision, and wiring happens once, in one place; a service that could
subscribe things at runtime would be a second composition root.

**Every method here is synchronous, deliberately.** Publishing happens in the
middle of crawl orchestration — between a dispatch and a fetch, inside the
politeness bookkeeping — and a synchronous signature is a structural guarantee
that no publish site can ever introduce a suspension point into a path that
must not have one. How delivery relates to publication is the dispatch
strategy's business: an inline dispatcher delivers before ``publish`` returns,
a queued one after it, and the signature is identical either way, which is
what lets the strategy be configuration rather than code.

Subscribers are synchronous for the matching reason: they are observers of
facts, not participants in the crawl, and an observer that needs I/O should
buffer locally and flush on its own schedule rather than borrow the crawl's
event loop time. Events describe what happened; nothing about what happens
next may depend on who heard.
"""

from typing import Protocol

from crawler.core.events import DomainEvent


class EventPublisher(Protocol):
    """Accepts domain events from the components where facts originate."""

    def publish(self, event: DomainEvent) -> None:
        """Hand ``event`` to whoever is listening, without waiting on them.

        Must never raise for a subscriber's failure and must never block on a
        subscriber's slowness beyond the dispatch strategy's own guarantees.
        A publisher is reporting a fact, and a fact does not become less true
        because an observer mishandled it — the one thing this call may cost
        the caller is the time the configured strategy says delivery costs.
        """
        ...


class EventSubscriber(Protocol):
    """Receives every published event, one at a time, in publication order."""

    @property
    def name(self) -> str:
        """Short stable identifier, used in metrics labels and failure logs."""
        ...

    def handle(self, event: DomainEvent) -> None:
        """Observe ``event``.

        Called once per event, in the order events were published. An
        exception raised here is contained by the dispatcher: it is counted,
        logged, and does not reach the publisher or the other subscribers.
        That containment is what makes it safe to add a subscriber without
        auditing every publish site — and it means a subscriber cannot use an
        exception to influence the crawl, which is the point.
        """
        ...


class EventDispatcher(EventPublisher, Protocol):
    """The full dispatch capability: publication plus subscription management.

    Consumed only at the composition root. Application services are handed
    this same object typed as :class:`EventPublisher`, which is how the type
    system enforces that subscription is a wiring decision rather than
    something business logic can do mid-crawl.
    """

    def subscribe(self, subscriber: EventSubscriber) -> None:
        """Register ``subscriber`` to receive every subsequently published event.

        Raises:
            ValueError: If the subscriber is already registered. A duplicate
                registration would deliver every event twice, and nothing
                that double-counts silently should exist in an observability
                path.
        """
        ...

    def unsubscribe(self, subscriber: EventSubscriber) -> None:
        """Remove ``subscriber`` from the delivery list.

        Raises:
            ValueError: If the subscriber is not registered. Removing
                something that is not there means the caller's picture of the
                wiring is wrong, which is worth hearing about.
        """
        ...
