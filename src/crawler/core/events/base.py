"""Base class for all domain events."""

from dataclasses import dataclass, field
from datetime import UTC, datetime
from uuid import UUID, uuid4


def _utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True, slots=True, kw_only=True)
class DomainEvent:
    """An immutable fact that occurred inside the crawler domain.

    Subclasses add their payload as additional keyword-only fields; identity
    and timing metadata are populated automatically.

    Attributes:
        event_id: Unique identity of this event instance.
        occurred_at: UTC time at which the event was created.
    """

    event_id: UUID = field(default_factory=uuid4)
    occurred_at: datetime = field(default_factory=_utc_now)
