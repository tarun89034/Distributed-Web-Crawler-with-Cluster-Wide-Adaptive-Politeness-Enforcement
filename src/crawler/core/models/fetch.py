"""The :class:`FetchResult` model."""

from dataclasses import dataclass
from datetime import datetime

from crawler.core.value_objects import URL


@dataclass(frozen=True, slots=True, kw_only=True)
class FetchResult:
    """Outcome of fetching a URL, as returned by the ``Fetcher`` port.

    Defined now so the ``Fetcher`` and ``Parser`` ports have a precise
    contract; no fetching is implemented in this milestone.

    Attributes:
        url: The URL that was fetched (after any redirects).
        status_code: HTTP status code of the final response.
        body: Raw response body.
        content_type: The ``Content-Type`` header value, if present.
        fetched_at: UTC time at which the response completed.
    """

    url: URL
    status_code: int
    body: bytes
    content_type: str | None
    fetched_at: datetime
