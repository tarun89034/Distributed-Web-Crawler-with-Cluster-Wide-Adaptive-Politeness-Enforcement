"""The :class:`NodeID` value object."""

import re
from dataclasses import dataclass
from uuid import uuid4

from crawler.core.exceptions import ValidationError

# One leading alphanumeric, then up to 63 characters of [A-Za-z0-9._-].
# Keeps identifiers safe for use inside Redis keys and log fields.
_NODE_ID_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")


@dataclass(frozen=True, slots=True)
class NodeID:
    """Unique identifier of a crawler node in the cluster.

    Node IDs appear in Redis keys, hash-ring entries, and log lines, so the
    accepted alphabet is deliberately restrictive.

    Raises:
        ValidationError: If the value is empty or contains disallowed
            characters.
    """

    value: str

    def __post_init__(self) -> None:
        if not _NODE_ID_PATTERN.fullmatch(self.value):
            raise ValidationError(
                f"invalid node id {self.value!r}: expected 1-64 characters of "
                "[A-Za-z0-9._-] starting with an alphanumeric"
            )

    @classmethod
    def generate(cls) -> "NodeID":
        """Return a new random node identifier (``node-<12 hex chars>``)."""
        return cls(f"node-{uuid4().hex[:12]}")

    def __str__(self) -> str:
        return self.value
