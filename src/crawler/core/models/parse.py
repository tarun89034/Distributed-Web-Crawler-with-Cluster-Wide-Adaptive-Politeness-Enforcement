"""The :class:`ParseResult` model."""

from dataclasses import dataclass, field

from crawler.core.domain import RobotsDirective
from crawler.core.value_objects import URL


@dataclass(frozen=True, slots=True, kw_only=True)
class ParseResult:
    """Everything extracted from one fetched page.

    The parser reports what a document *says*. It decides nothing: no URL is
    filtered for having been seen before, none is scheduled, and the canonical
    URL and robots directives are recorded rather than obeyed. Obeying them is
    a decision about the crawl, taken by ``CrawlerService`` against the
    ``RobotsPolicy`` and ``CanonicalPolicy`` ports — never here.

    Attributes:
        source_url: The URL the document was served from — the base that
            relative links were resolved against.
        discovered_urls: Every link found, in document order, resolved to
            absolute form and normalised. Duplicates are **preserved**:
            collapsing them is deduplication, which belongs to the
            Bloom-filter milestone and needs to happen across pages, not
            within one.
        title: Text of ``<title>``, stripped, or ``None`` if absent.
        meta_robots: Directives declared by ``<meta name="robots">``.
            Empty when the page declares none. Tokens outside the recognised
            set are ignored.
        canonical_url: The URL from ``<link rel="canonical">``, resolved and
            normalised, or ``None``. Recorded only — it does **not** replace
            ``source_url``, and this model carries no opinion about whether
            the claim should be believed. It is attacker-controlled page
            content; ``CanonicalPolicy`` decides what may be done with it.
        encoding: The encoding the body was actually decoded with.
        parse_duration_seconds: Wall-clock time spent parsing.
    """

    source_url: URL
    discovered_urls: tuple[URL, ...] = ()
    title: str | None = None
    meta_robots: frozenset[RobotsDirective] = field(default_factory=frozenset)
    canonical_url: URL | None = None
    encoding: str
    parse_duration_seconds: float

    @property
    def link_count(self) -> int:
        """Number of links discovered, including repeats."""
        return len(self.discovered_urls)

    @property
    def has_canonical(self) -> bool:
        """Whether the page declared a canonical URL."""
        return self.canonical_url is not None
