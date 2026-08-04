"""Tests for HTML parsing and link extraction."""

import dataclasses
from datetime import UTC, datetime

import pytest

from crawler.core.domain import RobotsDirective
from crawler.core.interfaces import Parser
from crawler.core.models import FetchResult, ParseResult
from crawler.core.value_objects import URL
from crawler.infrastructure.http import BeautifulSoupParser

NOW = datetime(2026, 8, 4, 12, 0, 0, tzinfo=UTC)
BASE = "https://example.com/docs/page.html"


def a_page(
    html: str | bytes,
    *,
    url: str = BASE,
    content_type: str | None = "text/html; charset=utf-8",
) -> FetchResult:
    """Return a FetchResult carrying ``html``, as the fetcher would."""
    body = html.encode() if isinstance(html, str) else html
    return FetchResult(
        requested_url=URL(url),
        final_url=URL(url),
        status_code=200,
        headers={"Content-Type": content_type} if content_type else {},
        body=body,
        content_type=content_type,
        content_length=len(body),
        elapsed_seconds=0.01,
        fetched_at=NOW,
    )


@pytest.fixture
def parser() -> BeautifulSoupParser:
    return BeautifulSoupParser()


def links(result: ParseResult) -> list[str]:
    return [url.value for url in result.discovered_urls]


class TestPortConformance:
    def test_parser_satisfies_the_port(self, parser: BeautifulSoupParser) -> None:
        port: Parser = parser
        assert isinstance(port.parse(a_page("<html></html>")), ParseResult)

    def test_repr_reports_the_backend(self, parser: BeautifulSoupParser) -> None:
        assert "html.parser" in repr(parser)


class TestSimplePage:
    def test_extracts_a_single_link(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page('<a href="https://other.example/x">x</a>'))
        assert links(result) == ["https://other.example/x"]

    def test_records_the_source_url(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page("<html></html>"))
        assert result.source_url == URL(BASE)

    def test_extracts_the_title(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page("<html><head><title> Hello </title></head></html>"))
        assert result.title == "Hello"

    def test_missing_title_is_none(self, parser: BeautifulSoupParser) -> None:
        assert parser.parse(a_page("<html></html>")).title is None

    def test_empty_title_is_none(self, parser: BeautifulSoupParser) -> None:
        assert parser.parse(a_page("<title>   </title>")).title is None

    def test_records_parse_duration(self, parser: BeautifulSoupParser) -> None:
        assert parser.parse(a_page("<html></html>")).parse_duration_seconds > 0

    def test_a_page_without_links_yields_none(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page("<html><body><p>text</p></body></html>"))
        assert result.discovered_urls == ()
        assert result.link_count == 0

    def test_result_is_immutable(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page("<html></html>"))
        with pytest.raises(dataclasses.FrozenInstanceError):
            result.title = "changed"  # type: ignore[misc]


class TestLinkResolution:
    def test_absolute_links_are_kept(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page('<a href="https://other.example/a">a</a>'))
        assert links(result) == ["https://other.example/a"]

    def test_root_relative_links_resolve(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page('<a href="/page">p</a>'))
        assert links(result) == ["https://example.com/page"]

    def test_parent_relative_links_resolve(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page('<a href="../about">a</a>'))
        assert links(result) == ["https://example.com/about"]

    def test_sibling_relative_links_resolve(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page('<a href="other.html">o</a>'))
        assert links(result) == ["https://example.com/docs/other.html"]

    def test_protocol_relative_links_inherit_the_scheme(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page('<a href="//cdn.example/asset">c</a>'))
        assert links(result) == ["https://cdn.example/asset"]

    def test_query_only_links_resolve_against_the_path(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page('<a href="?page=2">next</a>'))
        assert links(result) == ["https://example.com/docs/page.html?page=2"]

    def test_links_resolve_against_the_final_url_after_a_redirect(
        self, parser: BeautifulSoupParser
    ) -> None:
        # The redirected-to URL is the base, not the originally requested one.
        page = FetchResult(
            requested_url=URL("https://example.com/old"),
            final_url=URL("https://moved.example/new/"),
            status_code=200,
            headers={},
            body=b'<a href="child">c</a>',
            content_type="text/html",
            content_length=21,
            elapsed_seconds=0.01,
            fetched_at=NOW,
            redirect_count=1,
        )
        assert links(parser.parse(page)) == ["https://moved.example/new/child"]

    def test_base_href_overrides_the_document_url(self, parser: BeautifulSoupParser) -> None:
        # Ignoring <base> would produce confidently wrong URLs on every page
        # that declares one.
        html = '<head><base href="https://cdn.example/assets/"></head><a href="x.html">x</a>'
        assert links(parser.parse(a_page(html))) == ["https://cdn.example/assets/x.html"]

    def test_a_relative_base_href_resolves_first(self, parser: BeautifulSoupParser) -> None:
        html = '<head><base href="/root/"></head><a href="x.html">x</a>'
        assert links(parser.parse(a_page(html))) == ["https://example.com/root/x.html"]


class TestLinkFiltering:
    @pytest.mark.parametrize(
        "href",
        [
            "javascript:void(0)",
            "JavaScript:doThing()",
            "mailto:someone@example.com",
            "tel:+441234567890",
            "data:text/plain;base64,SGVsbG8=",
        ],
    )
    def test_unfetchable_schemes_are_ignored(self, parser: BeautifulSoupParser, href: str) -> None:
        assert parser.parse(a_page(f'<a href="{href}">x</a>')).discovered_urls == ()

    @pytest.mark.parametrize("href", ["#", "#section", "#top"])
    def test_fragment_only_links_are_ignored(self, parser: BeautifulSoupParser, href: str) -> None:
        assert parser.parse(a_page(f'<a href="{href}">x</a>')).discovered_urls == ()

    @pytest.mark.parametrize("href", ["", "   "])
    def test_empty_links_are_ignored(self, parser: BeautifulSoupParser, href: str) -> None:
        assert parser.parse(a_page(f'<a href="{href}">x</a>')).discovered_urls == ()

    def test_anchors_without_href_are_ignored(self, parser: BeautifulSoupParser) -> None:
        assert parser.parse(a_page("<a name=anchor>x</a>")).discovered_urls == ()

    def test_non_web_schemes_are_ignored(self, parser: BeautifulSoupParser) -> None:
        assert parser.parse(a_page('<a href="ftp://f.example/x">x</a>')).discovered_urls == ()

    def test_only_anchor_tags_are_read(self, parser: BeautifulSoupParser) -> None:
        # Images, scripts, and stylesheets are not crawlable links.
        html = """
            <img src="/image.png">
            <script src="/app.js"></script>
            <link rel="stylesheet" href="/style.css">
            <a href="/real">real</a>
        """
        assert links(parser.parse(a_page(html))) == ["https://example.com/real"]

    def test_surrounding_whitespace_is_trimmed(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page('<a href="  /page  ">p</a>'))
        assert links(result) == ["https://example.com/page"]

    def test_the_fragment_is_dropped_from_a_real_link(self, parser: BeautifulSoupParser) -> None:
        # Normalisation removes it: two URLs differing only by fragment
        # fetch identical responses.
        result = parser.parse(a_page('<a href="/page#section">p</a>'))
        assert links(result) == ["https://example.com/page"]


class TestNormalisationIsReused:
    def test_links_come_back_normalised(self, parser: BeautifulSoupParser) -> None:
        # The same canonical form the router would produce, because both use
        # normalize_url — a second normaliser would eventually disagree.
        result = parser.parse(a_page('<a href="HTTPS://EXAMPLE.COM:443/A?q=1#f">x</a>'))
        assert links(result) == ["https://example.com/A?q=1"]

    def test_spelling_variants_collapse_to_one_identity(self, parser: BeautifulSoupParser) -> None:
        html = """
            <a href="https://other.example/p">1</a>
            <a href="HTTPS://Other.Example/p">2</a>
            <a href="https://other.example:443/p">3</a>
        """
        assert set(links(parser.parse(a_page(html)))) == {"https://other.example/p"}


class TestDuplicates:
    def test_duplicate_links_are_preserved(self, parser: BeautifulSoupParser) -> None:
        # Deduplication belongs to the Bloom-filter milestone and has to
        # work across pages, so nothing is collapsed here.
        html = '<a href="/a">1</a><a href="/a">2</a><a href="/a">3</a>'
        assert links(parser.parse(a_page(html))) == ["https://example.com/a"] * 3

    def test_document_order_is_preserved(self, parser: BeautifulSoupParser) -> None:
        html = '<a href="/c">c</a><a href="/a">a</a><a href="/b">b</a>'
        assert links(parser.parse(a_page(html))) == [
            "https://example.com/c",
            "https://example.com/a",
            "https://example.com/b",
        ]


class TestCanonical:
    def test_canonical_link_is_extracted(self, parser: BeautifulSoupParser) -> None:
        html = '<link rel="canonical" href="https://example.com/canonical">'
        result = parser.parse(a_page(html))
        assert result.canonical_url == URL("https://example.com/canonical")
        assert result.has_canonical

    def test_relative_canonical_is_resolved(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page('<link rel="canonical" href="/canon">'))
        assert result.canonical_url == URL("https://example.com/canon")

    def test_canonical_is_normalised(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page('<link rel="canonical" href="HTTPS://EXAMPLE.COM:443/c">'))
        assert result.canonical_url == URL("https://example.com/c")

    def test_canonical_does_not_replace_the_source_url(self, parser: BeautifulSoupParser) -> None:
        # Recorded, not obeyed: acting on it is a crawl decision.
        html = '<link rel="canonical" href="https://example.com/other">'
        result = parser.parse(a_page(html))
        assert result.source_url == URL(BASE)
        assert result.canonical_url != result.source_url

    def test_absent_canonical_is_none(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page("<html></html>"))
        assert result.canonical_url is None
        assert not result.has_canonical

    def test_other_link_rels_are_ignored(self, parser: BeautifulSoupParser) -> None:
        html = '<link rel="stylesheet" href="/s.css"><link rel="next" href="/n">'
        assert parser.parse(a_page(html)).canonical_url is None

    def test_rel_matching_is_case_insensitive(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page('<link rel="CANONICAL" href="/c">'))
        assert result.canonical_url == URL("https://example.com/c")


class TestMetaRobots:
    @pytest.mark.parametrize(
        ("content", "expected"),
        [
            ("index", {RobotsDirective.INDEX}),
            ("noindex", {RobotsDirective.NOINDEX}),
            ("follow", {RobotsDirective.FOLLOW}),
            ("nofollow", {RobotsDirective.NOFOLLOW}),
            ("noindex, nofollow", {RobotsDirective.NOINDEX, RobotsDirective.NOFOLLOW}),
            ("index,follow", {RobotsDirective.INDEX, RobotsDirective.FOLLOW}),
        ],
    )
    def test_directives_are_extracted(
        self, parser: BeautifulSoupParser, content: str, expected: set[RobotsDirective]
    ) -> None:
        result = parser.parse(a_page(f'<meta name="robots" content="{content}">'))
        assert result.meta_robots == expected

    def test_matching_is_case_insensitive(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page('<meta name="ROBOTS" content="NoIndex, NOFOLLOW">'))
        assert result.meta_robots == {RobotsDirective.NOINDEX, RobotsDirective.NOFOLLOW}

    def test_absent_meta_is_empty(self, parser: BeautifulSoupParser) -> None:
        assert parser.parse(a_page("<html></html>")).meta_robots == frozenset()

    def test_unrecognised_tokens_are_ignored(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page('<meta name="robots" content="noarchive, noindex">'))
        assert result.meta_robots == {RobotsDirective.NOINDEX}

    def test_other_meta_names_are_ignored(self, parser: BeautifulSoupParser) -> None:
        html = '<meta name="description" content="noindex">'
        assert parser.parse(a_page(html)).meta_robots == frozenset()

    def test_directives_are_recorded_not_obeyed(self, parser: BeautifulSoupParser) -> None:
        # nofollow must not suppress extraction; interpretation is later.
        html = '<meta name="robots" content="nofollow"><a href="/still-found">x</a>'
        result = parser.parse(a_page(html))
        assert result.meta_robots == {RobotsDirective.NOFOLLOW}
        assert links(result) == ["https://example.com/still-found"]


class TestMalformedHtml:
    def test_unclosed_tags_still_parse(self, parser: BeautifulSoupParser) -> None:
        html = "<html><body><p>text<a href=/a>link<div>more"
        assert links(parser.parse(a_page(html))) == ["https://example.com/a"]

    def test_stray_closing_tags_are_tolerated(self, parser: BeautifulSoupParser) -> None:
        html = "</div></p><a href='/a'>x</a></span>"
        assert links(parser.parse(a_page(html))) == ["https://example.com/a"]

    def test_nested_anchors_are_tolerated(self, parser: BeautifulSoupParser) -> None:
        html = '<a href="/outer"><a href="/inner">x</a></a>'
        assert set(links(parser.parse(a_page(html)))) == {
            "https://example.com/outer",
            "https://example.com/inner",
        }

    def test_empty_document_parses(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page(""))
        assert result.discovered_urls == ()
        assert result.title is None

    def test_non_html_body_parses_without_error(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page(b'{"json": true}', content_type="application/json"))
        assert result.discovered_urls == ()

    def test_a_malformed_href_is_skipped_not_fatal(self, parser: BeautifulSoupParser) -> None:
        html = '<a href="http://">bad</a><a href="/good">good</a>'
        assert links(parser.parse(a_page(html))) == ["https://example.com/good"]


class TestEncodingIntegration:
    def test_utf8_content_is_decoded(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page("<title>café</title>"))
        assert result.title == "café"
        assert result.encoding == "utf-8"

    def test_latin1_declared_by_header(self, parser: BeautifulSoupParser) -> None:
        page = a_page(
            "<title>café</title>".encode("latin-1"),
            content_type="text/html; charset=iso-8859-1",
        )
        result = parser.parse(page)
        assert result.title == "café"
        assert result.encoding == "iso-8859-1"

    def test_meta_charset_is_used_without_a_header(self, parser: BeautifulSoupParser) -> None:
        body = '<meta charset="iso-8859-1"><title>café</title>'.encode("latin-1")
        result = parser.parse(a_page(body, content_type=None))
        assert result.title == "café"
        assert result.encoding == "iso-8859-1"

    def test_the_encoding_used_is_reported(self, parser: BeautifulSoupParser) -> None:
        result = parser.parse(a_page("<html></html>", content_type=None))
        assert result.encoding == "utf-8"

    def test_a_bom_does_not_break_tag_matching(self, parser: BeautifulSoupParser) -> None:
        # A surviving BOM before <html> upsets the first tag.
        body = "﻿<title>ok</title>".encode()
        result = parser.parse(a_page(body, content_type="text/html; charset=utf-8"))
        assert result.title == "ok"


class TestLargeDocuments:
    def test_a_page_with_many_links(self, parser: BeautifulSoupParser) -> None:
        html = "".join(f'<a href="/page/{index}">{index}</a>' for index in range(5_000))
        result = parser.parse(a_page(html))
        assert result.link_count == 5_000
        assert result.discovered_urls[0] == URL("https://example.com/page/0")
        assert result.discovered_urls[-1] == URL("https://example.com/page/4999")

    def test_a_large_body_with_few_links(self, parser: BeautifulSoupParser) -> None:
        html = "<p>" + ("filler text " * 50_000) + '</p><a href="/end">e</a>'
        result = parser.parse(a_page(html))
        assert links(result) == ["https://example.com/end"]
