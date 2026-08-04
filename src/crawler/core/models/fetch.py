"""The :class:`FetchResult` model."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from types import MappingProxyType

from crawler.core.value_objects import URL


@dataclass(frozen=True, slots=True, kw_only=True)
class FetchResult:
    """The outcome of retrieving one URL.

    The body is **raw bytes**, deliberately undecoded. Choosing a character
    encoding needs the ``Content-Type`` charset, a ``<meta>`` declaration,
    and sometimes a BOM or statistical guess — that is parsing work, and it
    belongs to the parser milestone. Handing over bytes keeps the fetcher
    honest about what it actually received.

    Attributes:
        requested_url: The URL asked for, before any redirect.
        final_url: The URL the response actually came from. Equal to
            ``requested_url`` when nothing redirected.
        status_code: HTTP status of the final response.
        headers: Response headers of the final response, with lower-cased
            names. Use :meth:`header` rather than indexing, since HTTP header
            names are case-insensitive.
        body: Raw response bytes, after transparent decompression.
        content_type: The raw ``Content-Type`` header value, charset and all,
            or ``None`` when the server sent none.
        content_length: Size of ``body`` in bytes. This is the decoded size
            actually held in memory, which differs from the
            ``Content-Length`` header whenever the response was compressed.
        elapsed_seconds: Wall-clock time from request start to body complete.
        fetched_at: UTC time at which the response completed.
        redirect_count: Number of redirects followed to reach ``final_url``.
    """

    requested_url: URL
    final_url: URL
    status_code: int
    headers: Mapping[str, str] = field(default_factory=dict)
    body: bytes
    content_type: str | None
    content_length: int
    elapsed_seconds: float
    fetched_at: datetime
    redirect_count: int = 0

    def __post_init__(self) -> None:
        # Wrapping on construction means the result is immutable whatever the
        # caller passed in, rather than immutable by convention.
        object.__setattr__(
            self,
            "headers",
            MappingProxyType({name.lower(): value for name, value in self.headers.items()}),
        )

    def header(self, name: str) -> str | None:
        """Return the response header ``name``, matched case-insensitively."""
        return self.headers.get(name.lower())

    @property
    def was_redirected(self) -> bool:
        """Whether reaching the response required following a redirect."""
        return self.redirect_count > 0

    @property
    def is_success(self) -> bool:
        """Whether the status is in the 2xx range."""
        return 200 <= self.status_code < 300

    @property
    def is_client_error(self) -> bool:
        """Whether the status is in the 4xx range."""
        return 400 <= self.status_code < 500

    @property
    def is_server_error(self) -> bool:
        """Whether the status is in the 5xx range."""
        return 500 <= self.status_code < 600
