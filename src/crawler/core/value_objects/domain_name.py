"""The :class:`DomainName` value object."""

import re
from dataclasses import dataclass

from crawler.core.exceptions import ValidationError

_MAX_DOMAIN_LENGTH = 253
# One DNS label: alphanumeric, optionally with inner hyphens, max 63 chars.
_LABEL_PATTERN = re.compile(r"[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?")


@dataclass(frozen=True, slots=True)
class DomainName:
    """A fully-qualified domain name, normalised to lower case.

    The domain is the unit of ownership and rate limiting in this crawler:
    exactly one node owns each domain at a time. Internationalised names are
    expected in their punycode (``xn--``) form.

    Raises:
        ValidationError: If the value is empty, too long, or any DNS label
            is malformed.
    """

    value: str

    def __post_init__(self) -> None:
        normalized = self.value.strip().lower()
        # Frozen dataclasses forbid assignment; object.__setattr__ is the
        # sanctioned escape hatch for normalisation during construction.
        object.__setattr__(self, "value", normalized)
        if not normalized:
            raise ValidationError("domain name must not be empty")
        if len(normalized) > _MAX_DOMAIN_LENGTH:
            raise ValidationError(
                f"domain name exceeds {_MAX_DOMAIN_LENGTH} characters: {normalized[:40]!r}…"
            )
        for label in normalized.split("."):
            if not _LABEL_PATTERN.fullmatch(label):
                raise ValidationError(f"invalid domain name {normalized!r}: bad label {label!r}")

    def __str__(self) -> str:
        return self.value
