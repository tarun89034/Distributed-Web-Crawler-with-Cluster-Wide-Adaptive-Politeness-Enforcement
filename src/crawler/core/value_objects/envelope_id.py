"""The :class:`EnvelopeID` value object."""

from dataclasses import dataclass
from uuid import UUID, uuid4

from crawler.core.exceptions import ValidationError


@dataclass(frozen=True, slots=True)
class EnvelopeID:
    """Unique identity of one forwarding envelope.

    This identifies a *transmission unit*, not a URL. Two independent
    discoveries of the same address produce two envelopes with two ids —
    collapsing those is crawl deduplication and belongs to the Bloom filter.
    What this identifies is the thing a retry may deliver twice: the receiver
    records ids it has already enqueued, so a redelivered envelope is
    acknowledged rather than queued a second time.

    A UUID rather than a hash of the payload: identity must be assigned once,
    by the sender, and survive every retry of that same send unchanged. A
    content hash would make two separate discoveries of one URL collide and
    silently drop real work.

    Raises:
        ValidationError: If constructed from anything but a :class:`UUID`.
    """

    value: UUID

    def __post_init__(self) -> None:
        if not isinstance(self.value, UUID):
            raise ValidationError(
                f"envelope id must be a UUID, got {type(self.value).__name__}; "
                "use EnvelopeID.parse() for a string"
            )

    @classmethod
    def generate(cls) -> "EnvelopeID":
        """Return a new random envelope identifier."""
        return cls(uuid4())

    @classmethod
    def parse(cls, raw: str) -> "EnvelopeID":
        """Return the identifier encoded in ``raw``.

        Raises:
            ValidationError: If ``raw`` is not a well-formed UUID.
        """
        try:
            return cls(UUID(raw))
        except (ValueError, AttributeError, TypeError) as exc:
            raise ValidationError(f"invalid envelope id {raw!r}: not a UUID") from exc

    def __str__(self) -> str:
        return str(self.value)
