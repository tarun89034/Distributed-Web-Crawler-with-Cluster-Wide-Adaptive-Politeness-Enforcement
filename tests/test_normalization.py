"""Tests for URL normalisation.

Each applied rule is tested, and each rule the module deliberately does not
apply is pinned too — an unlisted "improvement" that silently collapses two
distinct resources would lose crawl coverage.
"""

import pytest

from crawler.core.exceptions import ValidationError
from crawler.core.normalization import normalize_url
from crawler.core.value_objects import URL


def normalized(raw: str) -> str:
    return normalize_url(URL(raw)).value


class TestAppliedRules:
    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("HTTP://example.com/", "http://example.com/"),
            ("HtTpS://example.com/", "https://example.com/"),
        ],
    )
    def test_scheme_is_lowercased(self, raw: str, expected: str) -> None:
        assert normalized(raw) == expected

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("http://EXAMPLE.COM/", "http://example.com/"),
            ("http://Sub.Example.Com/a", "http://sub.example.com/a"),
        ],
    )
    def test_host_is_lowercased(self, raw: str, expected: str) -> None:
        assert normalized(raw) == expected

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("http://example.com:80/", "http://example.com/"),
            ("https://example.com:443/", "https://example.com/"),
        ],
    )
    def test_default_port_is_removed(self, raw: str, expected: str) -> None:
        assert normalized(raw) == expected

    @pytest.mark.parametrize(
        "raw",
        [
            "http://example.com:8080/",
            "https://example.com:8443/",
            "http://example.com:443/",  # 443 is not default for http.
            "https://example.com:80/",  # 80 is not default for https.
        ],
    )
    def test_non_default_port_is_kept(self, raw: str) -> None:
        assert ":" in normalized(raw).split("//", 1)[1]

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("http://example.com/a#section", "http://example.com/a"),
            ("http://example.com/a?q=1#frag", "http://example.com/a?q=1"),
            ("http://example.com/#", "http://example.com/"),
        ],
    )
    def test_fragment_is_removed(self, raw: str, expected: str) -> None:
        assert normalized(raw) == expected

    @pytest.mark.parametrize(
        "raw",
        [
            "http://example.com/search?q=hello+world",
            "http://example.com/a?b=2&a=1",
            "http://example.com/a?empty=",
            "http://example.com/a?flag",
        ],
    )
    def test_query_is_preserved_verbatim(self, raw: str) -> None:
        assert normalized(raw) == raw

    def test_query_parameter_order_is_not_changed(self) -> None:
        # Reordering would conflate pages that servers treat differently.
        assert normalized("http://example.com/a?b=2&a=1") == "http://example.com/a?b=2&a=1"

    def test_empty_path_becomes_root(self) -> None:
        assert normalized("http://example.com") == "http://example.com/"

    def test_root_path_is_unchanged(self) -> None:
        assert normalized("http://example.com/") == "http://example.com/"

    def test_userinfo_is_preserved(self) -> None:
        assert normalized("http://user:pw@example.com/a") == "http://user:pw@example.com/a"

    def test_username_without_password_is_preserved(self) -> None:
        assert normalized("http://user@example.com/a") == "http://user@example.com/a"


class TestDeliberatelyNotApplied:
    @pytest.mark.parametrize(
        "raw",
        ["http://example.com/a/", "http://example.com/a"],
    )
    def test_non_root_trailing_slash_is_untouched(self, raw: str) -> None:
        # /a and /a/ are frequently different resources.
        assert normalized(raw) == raw

    def test_trailing_slash_variants_stay_distinct(self) -> None:
        assert normalized("http://example.com/a") != normalized("http://example.com/a/")

    def test_dot_segments_are_not_resolved(self) -> None:
        # Left for duplicate detection, where the cost of a mistake is
        # measurable.
        assert normalized("http://example.com/a/../b") == "http://example.com/a/../b"

    def test_path_case_is_preserved(self) -> None:
        assert normalized("http://example.com/CaseSensitive") == "http://example.com/CaseSensitive"

    def test_percent_encoding_is_preserved(self) -> None:
        assert normalized("http://example.com/a%2Fb") == "http://example.com/a%2Fb"


class TestCombinedAndIdempotent:
    def test_all_rules_apply_together(self) -> None:
        raw = "HTTP://User@EXAMPLE.com:80?q=1#frag"
        assert normalized(raw) == "http://User@example.com/?q=1"

    @pytest.mark.parametrize(
        "raw",
        [
            "HTTP://EXAMPLE.com:80/a?q=1#frag",
            "https://example.com",
            "http://user:pw@example.com:8080/a/b?c=d",
            "http://example.com/a/",
        ],
    )
    def test_normalisation_is_idempotent(self, raw: str) -> None:
        once = normalize_url(URL(raw))
        assert normalize_url(once) == once

    def test_result_is_a_valid_url(self) -> None:
        assert isinstance(normalize_url(URL("HTTP://EXAMPLE.com")), URL)

    def test_equivalent_spellings_converge(self) -> None:
        variants = [
            "http://EXAMPLE.com",
            "HTTP://example.com:80",
            "http://example.com/#top",
            "http://example.com/",
        ]
        assert len({normalized(variant) for variant in variants}) == 1

    def test_ownership_key_is_stable_across_spellings(self) -> None:
        # The reason normalisation runs before routing: two spellings must
        # never resolve to different owners.
        first = normalize_url(URL("HTTP://EXAMPLE.com:80/a#x")).domain
        second = normalize_url(URL("http://example.com/a")).domain
        assert first == second


class TestRejections:
    def test_malformed_port_is_rejected(self) -> None:
        with pytest.raises(ValidationError):
            normalize_url(URL("http://example.com:notaport/"))
