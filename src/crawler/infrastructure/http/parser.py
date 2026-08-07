"""HTML parsing and link extraction.

Implements the :class:`~crawler.core.interfaces.Parser` port. Turns fetched
bytes into discovered URLs and decides nothing about them.
"""

import time
from typing import Final, final
from urllib.parse import urljoin

from bs4 import BeautifulSoup, Tag

from crawler.core.domain import RobotsDirective
from crawler.core.events import ParseCompleted, ParseStarted
from crawler.core.exceptions import ValidationError
from crawler.core.logging import get_logger
from crawler.core.models import FetchResult, ParseResult
from crawler.core.normalization import normalize_url
from crawler.core.value_objects import URL
from crawler.infrastructure.http.encoding import decode_body

_logger = get_logger(__name__)

#: Backend BeautifulSoup parses with. ``html.parser`` is part of the
#: standard library, so the crawler needs no compiled dependency and builds
#: anywhere. ``lxml`` is faster and can be selected per instance where it is
#: installed.
DEFAULT_BACKEND: Final = "html.parser"

#: Schemes that appear in ``href`` but never identify a fetchable page.
_UNFETCHABLE_SCHEMES: Final = frozenset({"javascript", "mailto", "tel", "data", "file"})

#: Directive tokens recognised in ``<meta name="robots">``.
_ROBOTS_TOKENS: Final = {directive.value: directive for directive in RobotsDirective}


@final
class BeautifulSoupParser:
    """Extracts links and metadata from fetched HTML.

    Reports what a document says. It does not filter URLs it has seen
    before, schedule anything, resolve ownership, or obey the canonical and
    robots declarations it records — each of those is a decision made
    elsewhere, on information the parser does not have.

    URLs are resolved to absolute form and then normalised through
    :func:`~crawler.core.normalization.normalize_url`, the same function the
    router uses. Sharing it is what guarantees a link found here and the
    same link submitted directly reduce to one identity; a second
    normaliser would eventually disagree with the first and silently split
    a host across two nodes.
    """

    __slots__ = ("_backend",)

    def __init__(self, *, backend: str = DEFAULT_BACKEND) -> None:
        """Initialise the parser.

        Args:
            backend: BeautifulSoup backend name. Defaults to the standard
                library's ``html.parser``; pass ``"lxml"`` where the faster
                backend is available.
        """
        self._backend = backend

    @property
    def backend(self) -> str:
        """The BeautifulSoup backend in use."""
        return self._backend

    def parse(self, page: FetchResult) -> ParseResult:
        """Return the links and metadata found in ``page``."""
        started = ParseStarted(url=page.final_url, content_length=page.content_length)
        _logger.debug(
            "parse started",
            extra={
                "event": type(started).__name__,
                "url": page.final_url.value,
                "bytes": page.content_length,
            },
        )
        start = time.perf_counter()

        text, encoding = decode_body(page.body, page.content_type)
        soup = BeautifulSoup(text, self._backend)
        base = self._resolution_base(soup, page.final_url)

        result = ParseResult(
            source_url=page.final_url,
            discovered_urls=self._extract_links(soup, base),
            title=self._extract_title(soup),
            meta_robots=self._extract_robots(soup),
            canonical_url=self._extract_canonical(soup, base),
            encoding=encoding,
            parse_duration_seconds=time.perf_counter() - start,
        )

        completed = ParseCompleted(
            url=page.final_url,
            number_of_links=result.link_count,
            parse_duration_seconds=result.parse_duration_seconds,
            encoding=encoding,
        )
        _logger.info(
            "parse completed",
            extra={
                "event": type(completed).__name__,
                "event_id": str(completed.event_id),
                "url": page.final_url.value,
                "number_of_links": result.link_count,
                "parse_duration_ms": round(result.parse_duration_seconds * 1000, 3),
                "encoding": encoding,
                "has_canonical": result.has_canonical,
            },
        )
        return result

    def _resolution_base(self, soup: BeautifulSoup, final_url: URL) -> str:
        """Return the base that relative links resolve against.

        Normally the URL the document was served from. A ``<base href>``
        overrides it, which is the whole purpose of that tag — ignoring it
        would produce confidently wrong URLs on every page that uses one.
        The declared base is itself resolved against the served URL, since
        it may be relative.
        """
        tag = soup.find("base", href=True)
        if isinstance(tag, Tag):
            declared = tag.get("href")
            if isinstance(declared, str) and declared.strip():
                return urljoin(final_url.value, declared.strip())
        return final_url.value

    def _extract_links(self, soup: BeautifulSoup, base: str) -> tuple[URL, ...]:
        """Return every usable ``<a href>`` target, in document order.

        Duplicates are kept: removing them is a separate decision, taken in
        the application layer, and it has to work across pages rather than
        within one.
        """
        found: list[URL] = []
        for anchor in soup.find_all("a", href=True):
            href = anchor.get("href")
            if not isinstance(href, str):
                continue
            url = self._resolve(href, base)
            if url is not None:
                found.append(url)
        return tuple(found)

    def _resolve(self, href: str, base: str) -> URL | None:
        """Return ``href`` as an absolute, normalised URL, or ``None``.

        ``None`` means the link is not something the crawler can fetch —
        empty, a bare fragment, a non-web scheme, or malformed.
        """
        candidate = href.strip()
        if not candidate or candidate.startswith("#"):
            return None
        if self._scheme_of(candidate) in _UNFETCHABLE_SCHEMES:
            return None

        # urljoin handles protocol-relative targets (//host/path) by
        # inheriting the base's scheme.
        absolute = urljoin(base, candidate)
        try:
            return normalize_url(URL(absolute))
        except ValidationError:
            # Not a fetchable web URL — a scheme the crawler does not
            # handle, or a malformed target. Skipping is correct; a page
            # full of odd links should not fail to parse.
            _logger.debug("skipping unusable link", extra={"href": candidate})
            return None

    @staticmethod
    def _scheme_of(candidate: str) -> str:
        """Return the lower-cased scheme of ``candidate``, or ``""``.

        Read directly rather than via ``urlsplit`` so that a value like
        ``javascript:void(0)`` is classified without the cost — and the
        occasional parse error — of full URL splitting.
        """
        head, separator, _ = candidate.partition(":")
        if not separator or "/" in head or "?" in head or "#" in head:
            return ""
        return head.strip().lower()

    @staticmethod
    def _extract_title(soup: BeautifulSoup) -> str | None:
        """Return the stripped ``<title>`` text, or ``None``."""
        tag = soup.find("title")
        if not isinstance(tag, Tag):
            return None
        text = tag.get_text(strip=True)
        return text or None

    @staticmethod
    def _extract_robots(soup: BeautifulSoup) -> frozenset[RobotsDirective]:
        """Return the directives declared by ``<meta name="robots">``.

        Tokens outside the recognised set are ignored: the parser records
        only what it can name, and interpreting the rest is a later
        milestone's job.
        """
        directives: set[RobotsDirective] = set()
        for tag in soup.find_all("meta"):
            name = tag.get("name")
            if not isinstance(name, str) or name.strip().lower() != "robots":
                continue
            content = tag.get("content")
            if not isinstance(content, str):
                continue
            for token in content.split(","):
                directive = _ROBOTS_TOKENS.get(token.strip().lower())
                if directive is not None:
                    directives.add(directive)
        return frozenset(directives)

    def _extract_canonical(self, soup: BeautifulSoup, base: str) -> URL | None:
        """Return the ``<link rel="canonical">`` target, resolved and normalised.

        Recorded only. Replacing the source URL with it would be a crawl
        decision, and the parser makes none.
        """
        for tag in soup.find_all("link", href=True):
            rel = tag.get("rel")
            # BeautifulSoup returns rel as a list, since it is a
            # space-separated attribute.
            values = rel if isinstance(rel, list) else [rel]
            if not any(isinstance(value, str) and value.lower() == "canonical" for value in values):
                continue
            href = tag.get("href")
            if isinstance(href, str):
                return self._resolve(href, base)
        return None

    def __repr__(self) -> str:
        return f"BeautifulSoupParser(backend={self._backend!r})"
