"""HTTP adapters.

Holds the :class:`~crawler.core.interfaces.Fetcher` implementation and the
session that owns its connection pool. The ``Parser`` implementation arrives
with the parsing milestone; this package only downloads bytes.
"""

from crawler.infrastructure.http.fetcher import AiohttpFetcher
from crawler.infrastructure.http.session import (
    ACCEPT_ENCODING,
    HttpSessionProvider,
    build_default_headers,
)

__all__ = [
    "ACCEPT_ENCODING",
    "AiohttpFetcher",
    "HttpSessionProvider",
    "build_default_headers",
]
