"""HTTP adapters.

Holds the :class:`~crawler.core.interfaces.Fetcher` implementation and the
session that owns its connection pool, the
:class:`~crawler.core.interfaces.Parser` that turns fetched bytes into
discovered URLs, and the :class:`~crawler.core.interfaces.RobotsPolicy` that
decides which of those URLs the crawler is permitted to request.

It also holds the :class:`~crawler.core.interfaces.CanonicalPolicy`, which
belongs here for the same reason the robots policy does: both interpret
something a *page* published, and neither acts on its own answer.
"""

from crawler.infrastructure.http.address_guard import (
    AddressGuard,
    GuardedResolver,
    build_resolver,
    forbidden_reason,
)
from crawler.infrastructure.http.canonical_policy import SameHostCanonicalPolicy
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
from crawler.infrastructure.http.robots import (
    MAX_CRAWL_DELAY_SECONDS,
    ROBOTS_PATH,
    WILDCARD_AGENT,
    CachingRobotsPolicy,
    PatternTest,
    RobotsMatcher,
    RobotsTxtParser,
    origin_of,
    path_of,
    product_token,
    robots_url_for,
)
from crawler.infrastructure.http.session import (
    ACCEPT_ENCODING,
    HttpSessionProvider,
    build_default_headers,
)

__all__ = [
    "ACCEPT_ENCODING",
    "DEFAULT_BACKEND",
    "FALLBACK_ENCODING",
    "MAX_CRAWL_DELAY_SECONDS",
    "ROBOTS_PATH",
    "WILDCARD_AGENT",
    "AddressGuard",
    "AiohttpFetcher",
    "BeautifulSoupParser",
    "CachingRobotsPolicy",
    "GuardedResolver",
    "HttpSessionProvider",
    "PatternTest",
    "RobotsMatcher",
    "RobotsTxtParser",
    "SameHostCanonicalPolicy",
    "build_default_headers",
    "build_resolver",
    "charset_from_bom",
    "charset_from_content_type",
    "charset_from_meta",
    "decode_body",
    "detect_encoding",
    "forbidden_reason",
    "origin_of",
    "path_of",
    "product_token",
    "robots_url_for",
]
