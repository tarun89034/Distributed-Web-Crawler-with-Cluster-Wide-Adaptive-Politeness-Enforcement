"""The :class:`URL` value object."""

from dataclasses import dataclass
from urllib.parse import urlsplit

from crawler.core.exceptions import ValidationError
from crawler.core.value_objects.domain_name import DomainName

_ALLOWED_SCHEMES = frozenset({"http", "https"})
_MAX_URL_LENGTH = 8192


@dataclass(frozen=True, slots=True)
class URL:
    """An absolute ``http``/``https`` URL.

    Only absolute web URLs are representable: relative references discovered
    during parsing must be resolved against their base before constructing a
    ``URL``.

    Raises:
        ValidationError: If the value is empty, too long, malformed, uses a
            non-web scheme, or lacks a host.
    """

    value: str

    def __post_init__(self) -> None:
        if not self.value:
            raise ValidationError("url must not be empty")
        if len(self.value) > _MAX_URL_LENGTH:
            raise ValidationError(f"url exceeds {_MAX_URL_LENGTH} characters")
        try:
            parts = urlsplit(self.value)
        except ValueError as exc:
            raise ValidationError(f"malformed url: {self.value!r}") from exc
        if parts.scheme not in _ALLOWED_SCHEMES:
            raise ValidationError(
                f"unsupported url scheme {parts.scheme!r} in {self.value!r}: "
                "only http and https are crawlable"
            )
        if not parts.hostname:
            raise ValidationError(f"url has no host: {self.value!r}")

    @property
    def scheme(self) -> str:
        """The URL scheme (``http`` or ``https``)."""
        return urlsplit(self.value).scheme

    @property
    def host(self) -> str:
        """The lower-cased host component, without port."""
        host = urlsplit(self.value).hostname
        if host is None:  # Guarded by __post_init__; kept for type narrowing.
            raise ValidationError(f"url has no host: {self.value!r}")
        return host

    @property
    def domain(self) -> DomainName:
        """The host as a :class:`DomainName` — the crawler's ownership key."""
        return DomainName(self.host)

    def __str__(self) -> str:
        return self.value
