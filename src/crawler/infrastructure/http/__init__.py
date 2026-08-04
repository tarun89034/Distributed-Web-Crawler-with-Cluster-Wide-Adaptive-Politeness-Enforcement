"""HTTP adapters.

Holds the :class:`~crawler.core.interfaces.Fetcher` implementation and the
session that owns its connection pool, plus the
:class:`~crawler.core.interfaces.Parser` that turns fetched bytes into
discovered URLs.
"""

from crawler.infrastructure.http.encoding import (
    FALLBACK_ENCODING,
    charset_from_bom,
    charset_from_content_type,
    charset_from_meta,
    decode_body,
    detect_encoding,
)
from crawler.infrastructure.http.fetcher import AiohttpFetcher
from crawler.infrastructure.http.parser import DEFAULT_BACKEND, BeautifulSoupParser
from crawler.infrastructure.http.session import (
    ACCEPT_ENCODING,
    HttpSessionProvider,
    build_default_headers,
)

__all__ = [
    "ACCEPT_ENCODING",
    "DEFAULT_BACKEND",
    "FALLBACK_ENCODING",
    "AiohttpFetcher",
    "BeautifulSoupParser",
    "HttpSessionProvider",
    "build_default_headers",
    "charset_from_bom",
    "charset_from_content_type",
    "charset_from_meta",
    "decode_body",
    "detect_encoding",
]
