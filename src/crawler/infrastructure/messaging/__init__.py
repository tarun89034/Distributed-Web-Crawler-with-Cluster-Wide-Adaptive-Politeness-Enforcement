"""Messaging adapters.

Holds the :class:`~crawler.core.interfaces.EventDispatcher` implementations
that carry published domain events to subscribers, and the built-in
subscribers that observe the stream. In-process only, deliberately: the
events are facts about *this node*, their consumers run beside them, and a
broker would add a network hop, a serialisation format, and an availability
question to a path whose whole job is to never affect the crawl.
"""

from crawler.infrastructure.messaging.dispatcher import (
    InlineEventDispatcher,
    QueuedEventDispatcher,
)
from crawler.infrastructure.messaging.subscribers import (
    CONCERNING_EVENTS,
    DEFAULT_RECORDER_CAPACITY,
    DiagnosticsSubscriber,
    LoggingSubscriber,
    MetricsSubscriber,
    RecordedEvent,
)

__all__ = [
    "CONCERNING_EVENTS",
    "DEFAULT_RECORDER_CAPACITY",
    "DiagnosticsSubscriber",
    "InlineEventDispatcher",
    "LoggingSubscriber",
    "MetricsSubscriber",
    "QueuedEventDispatcher",
    "RecordedEvent",
]
