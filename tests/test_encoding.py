"""Tests for character encoding detection and decoding."""

import codecs

import pytest

from crawler.infrastructure.http import (
    FALLBACK_ENCODING,
    charset_from_bom,
    charset_from_content_type,
    charset_from_meta,
    decode_body,
    detect_encoding,
)


class TestContentTypeCharset:
    @pytest.mark.parametrize(
        ("header", "expected"),
        [
            ("text/html; charset=utf-8", "utf-8"),
            ("text/html;charset=ISO-8859-1", "ISO-8859-1"),
            ("text/html; charset='windows-1252'", "windows-1252"),
            ('text/html; charset="utf-8"', "utf-8"),
            ("text/html; CHARSET=utf-8", "utf-8"),
            ("text/html ; charset = utf-8", "utf-8"),
        ],
    )
    def test_charset_is_extracted(self, header: str, expected: str) -> None:
        assert charset_from_content_type(header) == expected

    @pytest.mark.parametrize("header", [None, "", "text/html", "application/json"])
    def test_absent_charset_is_none(self, header: str | None) -> None:
        assert charset_from_content_type(header) is None


class TestMetaCharset:
    def test_html5_form(self) -> None:
        assert charset_from_meta(b'<html><meta charset="utf-8"></html>') == "utf-8"

    def test_unquoted_form(self) -> None:
        assert charset_from_meta(b"<meta charset=iso-8859-1>") == "iso-8859-1"

    def test_http_equiv_form(self) -> None:
        body = b'<meta http-equiv="Content-Type" content="text/html; charset=windows-1252">'
        assert charset_from_meta(body) == "windows-1252"

    def test_absent_declaration_is_none(self) -> None:
        assert charset_from_meta(b"<html><body>no declaration</body></html>") is None

    def test_declaration_beyond_the_scan_window_is_ignored(self) -> None:
        # The standard requires it near the top; scanning the whole document
        # would mean reading megabytes to answer a header question.
        body = b"<!--" + b"x" * 8000 + b'--><meta charset="utf-8">'
        assert charset_from_meta(body) is None

    def test_scan_works_on_undecoded_bytes(self) -> None:
        # The point of scanning raw: the encoding is not known yet.
        body = '<meta charset="utf-8"><p>café</p>'.encode("latin-1")
        assert charset_from_meta(body) == "utf-8"


class TestBom:
    @pytest.mark.parametrize(
        ("mark", "expected"),
        [
            (codecs.BOM_UTF8, "utf-8-sig"),
            (codecs.BOM_UTF16_LE, "utf-16-le"),
            (codecs.BOM_UTF16_BE, "utf-16-be"),
            (codecs.BOM_UTF32_LE, "utf-32-le"),
            (codecs.BOM_UTF32_BE, "utf-32-be"),
        ],
    )
    def test_marks_are_recognised(self, mark: bytes, expected: str) -> None:
        assert charset_from_bom(mark + b"<html>") == expected

    def test_utf32_le_is_not_mistaken_for_utf16_le(self) -> None:
        # UTF-32-LE begins with the UTF-16-LE mark, so order matters.
        assert charset_from_bom(codecs.BOM_UTF32_LE + b"\x00") == "utf-32-le"

    def test_no_mark_is_none(self) -> None:
        assert charset_from_bom(b"<html>") is None


class TestDetectionPrecedence:
    def test_content_type_wins(self) -> None:
        body = b'<meta charset="iso-8859-1">'
        assert detect_encoding(body, "text/html; charset=utf-8") == "utf-8"

    def test_meta_is_used_without_a_header_charset(self) -> None:
        body = b'<meta charset="iso-8859-1">'
        assert detect_encoding(body, "text/html") == "iso-8859-1"

    def test_bom_is_used_when_nothing_declares(self) -> None:
        assert detect_encoding(codecs.BOM_UTF16_LE + b"<", None) == "utf-16-le"

    def test_utf8_is_the_fallback(self) -> None:
        assert detect_encoding(b"<html></html>", None) == FALLBACK_ENCODING

    def test_an_unknown_header_charset_is_skipped(self) -> None:
        # A typo in a header must not stop the page being read.
        body = b'<meta charset="iso-8859-1">'
        assert detect_encoding(body, "text/html; charset=utf-99") == "iso-8859-1"

    def test_unknown_names_everywhere_fall_back(self) -> None:
        body = b'<meta charset="not-a-real-encoding">'
        assert detect_encoding(body, "text/html; charset=also-fake") == FALLBACK_ENCODING


class TestDecoding:
    def test_utf8_body(self) -> None:
        text, encoding = decode_body("café".encode(), "text/html; charset=utf-8")
        assert text == "café"
        assert encoding == "utf-8"

    def test_latin1_body(self) -> None:
        text, encoding = decode_body("café".encode("latin-1"), "text/html; charset=iso-8859-1")
        assert text == "café"
        assert encoding == "iso-8859-1"

    def test_bom_is_stripped_from_the_text(self) -> None:
        # utf-8 keeps the mark where utf-8-sig would consume it; left in
        # place it becomes a stray character before the first tag.
        body = codecs.BOM_UTF8 + b"<html></html>"
        text, _ = decode_body(body, "text/html; charset=utf-8")
        assert text == "<html></html>"
        assert not text.startswith("﻿")

    def test_bom_detected_encoding_also_yields_clean_text(self) -> None:
        text, encoding = decode_body(codecs.BOM_UTF8 + b"<html></html>", None)
        assert encoding == "utf-8-sig"
        assert text == "<html></html>"

    def test_a_mislabelled_body_falls_back_to_utf8(self) -> None:
        # Declared utf-16 but actually utf-8: strict decoding fails, and the
        # fallback succeeds rather than the failure being ignored.
        body = b"<html><body>plain ascii</body></html>"
        text, encoding = decode_body(body, "text/html; charset=utf-16")
        assert "plain ascii" in text
        assert encoding == FALLBACK_ENCODING

    def test_undecodable_bytes_use_replacement_as_a_last_resort(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        # Invalid under both the declared encoding and the fallback. The
        # page is still read, but never silently: the log records it.
        body = b"<html>\xff\xfe\xfa invalid</html>"
        with caplog.at_level("WARNING"):
            text, _ = decode_body(body, "text/html; charset=utf-8")
        assert "invalid" in text
        assert any("replacement" in record.message for record in caplog.records)

    def test_decoding_failures_are_logged(self, caplog: pytest.LogCaptureFixture) -> None:
        with caplog.at_level("WARNING"):
            decode_body(b"<html>ok</html>", "text/html; charset=utf-16")
        assert any("strict decode failed" in record.message for record in caplog.records)

    def test_empty_body_decodes(self) -> None:
        text, encoding = decode_body(b"", "text/html; charset=utf-8")
        assert text == ""
        assert encoding == "utf-8"
