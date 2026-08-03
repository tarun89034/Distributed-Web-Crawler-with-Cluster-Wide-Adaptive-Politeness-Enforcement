"""Tests for value object validation, normalisation, and equality."""

import dataclasses

import pytest

from crawler.core.exceptions import ValidationError
from crawler.core.value_objects import URL, DomainName, NodeID


class TestNodeID:
    def test_accepts_reasonable_identifiers(self) -> None:
        assert NodeID("node-1").value == "node-1"
        assert NodeID("crawler.eu-west.02").value == "crawler.eu-west.02"

    @pytest.mark.parametrize("bad", ["", "-leading-dash", "has space", "a" * 65, "naïve"])
    def test_rejects_invalid_identifiers(self, bad: str) -> None:
        with pytest.raises(ValidationError):
            NodeID(bad)

    def test_generate_produces_valid_unique_ids(self) -> None:
        first, second = NodeID.generate(), NodeID.generate()
        assert first != second
        assert first.value.startswith("node-")

    def test_compares_by_value(self) -> None:
        assert NodeID("node-1") == NodeID("node-1")
        assert NodeID("node-1") != NodeID("node-2")

    def test_is_immutable(self) -> None:
        node_id = NodeID("node-1")
        with pytest.raises(dataclasses.FrozenInstanceError):
            node_id.value = "other"  # type: ignore[misc]


class TestDomainName:
    def test_normalises_to_lower_case(self) -> None:
        assert DomainName("EXAMPLE.Com").value == "example.com"

    def test_accepts_multi_label_and_punycode(self) -> None:
        assert DomainName("sub.example.co.uk").value == "sub.example.co.uk"
        assert DomainName("xn--bcher-kva.example").value == "xn--bcher-kva.example"

    @pytest.mark.parametrize(
        "bad",
        ["", "-example.com", "example-.com", "exa mple.com", "example..com", "a" * 254],
    )
    def test_rejects_invalid_domains(self, bad: str) -> None:
        with pytest.raises(ValidationError):
            DomainName(bad)

    def test_compares_by_normalised_value(self) -> None:
        assert DomainName("Example.COM") == DomainName("example.com")


class TestURL:
    def test_accepts_http_and_https(self) -> None:
        assert URL("http://example.com/a").scheme == "http"
        assert URL("https://example.com/a?q=1").scheme == "https"

    def test_exposes_host_and_domain(self) -> None:
        url = URL("https://Sub.Example.COM:8443/path")
        assert url.host == "sub.example.com"
        assert url.domain == DomainName("sub.example.com")

    @pytest.mark.parametrize(
        "bad",
        ["", "ftp://example.com/file", "example.com/no-scheme", "https://", "http:///path"],
    )
    def test_rejects_non_web_urls(self, bad: str) -> None:
        with pytest.raises(ValidationError):
            URL(bad)

    def test_rejects_oversized_urls(self) -> None:
        with pytest.raises(ValidationError):
            URL("https://example.com/" + "a" * 9000)

    def test_compares_by_value(self) -> None:
        assert URL("https://example.com/a") == URL("https://example.com/a")
        assert URL("https://example.com/a") != URL("https://example.com/b")
