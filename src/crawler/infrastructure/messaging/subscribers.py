"""The built-in event subscribers: counting, logging, and remembering.

Each implements the :class:`~crawler.core.interfaces.EventSubscriber` port
and observes the stream for one purpose. None of them touches the network, a
store, or a lock, which is what makes inline dispatch affordable — and none
of them feeds anything back into the crawl, which is what makes them safe.

They hold state the observability surface *reads*, in the same relationship
the frontier and the politeness controller already have with the metrics
collector: the subscriber accumulates because the events flow through it for
its own reasons, and the collector turns an immutable snapshot of that into
exposition. Nothing is counted specially for a scrape.
"""

from collections import Counter, deque
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType
from typing import Final, final
from uuid import UUID

from crawler.core.clock import Clock, system_clock
from crawler.core.events import DomainEvent
from crawler.core.logging import get_logger

#: The uniform event stream logs under its own name, so a deployment can set
#: its level independently of the services' own records.
_stream_logger = get_logger("crawler.events.stream")

#: How many recent events the flight recorder holds by default. Enough to
#: reconstruct the half-minute before a fault at ordinary crawl rates, small
#: enough that the recorder is never a memory question.
DEFAULT_RECORDER_CAPACITY: Final = 256

#: Event types the flight recorder counts as trouble. Deliberately the
#: *unexpected* kinds only: a ``DispatchBlocked`` or a ``RobotsDenied`` is
#: the system obeying a rule, and counting obedience as trouble would teach
#: operators to ignore the counter.
CONCERNING_EVENTS: Final = frozenset(
    {
        "FetchFailed",
        "EnvelopeRejected",
        "NodeSuspected",
        "NodeUnavailable",
    }
)


@final
class MetricsSubscriber:
    """Counts every event by type.

    The dispatcher already counts *how many* events flowed; this answers
    *of what kind*, which is the question an operator actually has — a
    thousand events meaning a healthy crawl and a thousand meaning a fetch
    failing in a loop look identical in a total and nothing alike here.

    Event type names are a bounded label set (there are a few dozen event
    classes and the number changes only with a code change), so exposing them
    as a metric label is safe where a per-domain label would not be.
    """

    __slots__ = ("_counts",)

    name = "metrics"

    def __init__(self) -> None:
        self._counts: Counter[str] = Counter()

    def handle(self, event: DomainEvent) -> None:
        """Count ``event`` under its type name."""
        self._counts[type(event).__name__] += 1

    @property
    def total(self) -> int:
        """Events observed, of every type."""
        return sum(self._counts.values())

    def counts(self) -> Mapping[str, int]:
        """Return events observed per type, as an immutable view."""
        return MappingProxyType(dict(self._counts))

    def count_of(self, event_type: str) -> int:
        """Return how many events of ``event_type`` have been observed."""
        return self._counts.get(event_type, 0)

    def __repr__(self) -> str:
        return f"MetricsSubscriber(types={len(self._counts)}, total={self.total})"


@final
class LoggingSubscriber:
    """Logs every event in one uniform, machine-readable shape.

    The services already log their events at INFO with the context only they
    have — latencies, byte counts, peer identities. This subscriber is not a
    replacement and does not compete: it emits one record per event, in one
    shape, under one logger name (``crawler.events.stream``), at DEBUG. That
    is the stream a log pipeline can parse without knowing every service's
    fields, and the DEBUG level is what keeps it from doubling every line of
    an ordinary deployment's output — turning it up is a logging
    configuration decision, made where those are made.
    """

    __slots__ = ()

    name = "logging"

    def handle(self, event: DomainEvent) -> None:
        """Emit ``event`` on the uniform stream."""
        _stream_logger.debug(
            "event",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "occurred_at": event.occurred_at.isoformat(),
            },
        )

    def __repr__(self) -> str:
        return "LoggingSubscriber()"


@dataclass(frozen=True, slots=True, kw_only=True)
class RecordedEvent:
    """One entry in the flight recorder.

    Deliberately not the event itself. An event may hold a snapshot, a
    heartbeat, or a membership view, and a ring buffer of those would keep
    hundreds of object graphs alive for the lifetime of the recorder. What a
    post-mortem needs is *which* facts happened in *what order* at *what
    time*; the identity is enough to find the full record in the log.
    """

    event_type: str
    event_id: UUID
    occurred_at: datetime
    recorded_at: datetime


@final
class DiagnosticsSubscriber:
    """A flight recorder: the most recent events, in order, bounded.

    Logs answer "what happened around 14:02"; this answers "what were the
    last things that happened", which is the question actually asked at a
    fault — read backwards from the end. It is kept in memory precisely so
    it survives log rotation, level filtering, and a stream nobody enabled.

    It also keeps a running count of the *concerning* event types, so the
    health surface can say "N failure-shaped events since start" without
    walking the ring.
    """

    __slots__ = ("_clock", "_concerning", "_recent")

    name = "diagnostics"

    def __init__(
        self,
        *,
        capacity: int = DEFAULT_RECORDER_CAPACITY,
        clock: Clock | None = None,
    ) -> None:
        """Initialise the recorder.

        Args:
            capacity: Events remembered. The oldest is dropped past it —
                unlike the dispatch queue, this *should* evict from the
                front, because a recorder exists to hold the newest history.
            clock: Source of the recording timestamp. Injected, so a test
                can assert on the timeline without racing a real clock.

        Raises:
            ValueError: If ``capacity`` is below 1.
        """
        if capacity < 1:
            raise ValueError(f"recorder capacity must be >= 1, got {capacity}")
        self._clock = clock if clock is not None else system_clock
        self._recent: deque[RecordedEvent] = deque(maxlen=capacity)
        self._concerning: Counter[str] = Counter()

    def handle(self, event: DomainEvent) -> None:
        """Remember ``event``, and count it if it is failure-shaped."""
        event_type = type(event).__name__
        self._recent.append(
            RecordedEvent(
                event_type=event_type,
                event_id=event.event_id,
                occurred_at=event.occurred_at,
                recorded_at=self._clock(),
            )
        )
        if event_type in CONCERNING_EVENTS:
            self._concerning[event_type] += 1

    @property
    def capacity(self) -> int:
        """Most events the recorder holds."""
        # maxlen is set in __init__ and never None; asserted for the type.
        assert self._recent.maxlen is not None
        return self._recent.maxlen

    def recent(self, limit: int | None = None) -> tuple[RecordedEvent, ...]:
        """Return the remembered events, oldest first.

        Args:
            limit: Return only the newest ``limit`` of them.
        """
        events = tuple(self._recent)
        if limit is not None and limit < len(events):
            return events[len(events) - limit :]
        return events

    def concerning_counts(self) -> Mapping[str, int]:
        """Return how many failure-shaped events have been observed, by type.

        Cumulative since start, not windowed to the ring: the ring bounds
        *memory*, and making it also bound the counts would have a fault's
        magnitude depend on how chatty the crawl was afterwards.
        """
        return MappingProxyType(dict(self._concerning))

    @property
    def concerning_total(self) -> int:
        """Failure-shaped events observed since start, of every kind."""
        return sum(self._concerning.values())

    def last_event_at(self) -> datetime | None:
        """When the most recent event was recorded, or ``None`` if none was."""
        if not self._recent:
            return None
        return self._recent[-1].recorded_at

    def __repr__(self) -> str:
        return (
            f"DiagnosticsSubscriber(held={len(self._recent)}/{self.capacity}, "
            f"concerning={self.concerning_total})"
        )
