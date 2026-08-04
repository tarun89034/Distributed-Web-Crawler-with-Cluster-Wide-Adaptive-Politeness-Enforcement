"""Character encoding detection for fetched documents.

The fetcher deliberately hands over raw bytes, so this is where the encoding
question is finally answered. It needs answering from several sources that
routinely disagree, and no single one is reliable on its own.
"""

import codecs
import re
from typing import Final

from crawler.core.logging import get_logger

_logger = get_logger(__name__)

#: Used when every other source is silent or unusable.
FALLBACK_ENCODING: Final = "utf-8"

#: How far into the body to look for a ``<meta>`` declaration. The HTML
#: standard requires it inside the first 1024 bytes; a little slack costs
#: nothing and catches documents with long comments above it.
_META_SCAN_BYTES: Final = 4096

#: Byte-order marks, longest first — UTF-32-LE starts with the UTF-16-LE
#: mark, so testing the short one first would misidentify it.
_BOMS: Final[tuple[tuple[bytes, str], ...]] = (
    (codecs.BOM_UTF32_LE, "utf-32-le"),
    (codecs.BOM_UTF32_BE, "utf-32-be"),
    (codecs.BOM_UTF8, "utf-8-sig"),
    (codecs.BOM_UTF16_LE, "utf-16-le"),
    (codecs.BOM_UTF16_BE, "utf-16-be"),
)

_CHARSET_IN_CONTENT_TYPE: Final = re.compile(r"charset\s*=\s*[\"']?([\w.:+-]+)", re.IGNORECASE)
_META_CHARSET: Final = re.compile(rb"<meta[^>]+charset\s*=\s*[\"']?\s*([\w.:+-]+)", re.IGNORECASE)


def charset_from_content_type(content_type: str | None) -> str | None:
    """Return the charset named by a ``Content-Type`` header, if any."""
    if not content_type:
        return None
    match = _CHARSET_IN_CONTENT_TYPE.search(content_type)
    return match.group(1) if match else None


def charset_from_meta(body: bytes) -> str | None:
    """Return the charset declared by a ``<meta>`` tag near the top of ``body``.

    Matches both the HTML5 ``<meta charset="…">`` form and the older
    ``<meta http-equiv="Content-Type" content="…; charset=…">``, since the
    charset token looks the same in each.

    The scan runs over raw bytes because the whole point is that the
    encoding is not yet known; ASCII-compatible encodings — which every
    encoding declaring itself this way must be — keep the token readable.
    """
    match = _META_CHARSET.search(body[:_META_SCAN_BYTES])
    if match is None:
        return None
    return match.group(1).decode("ascii", errors="ignore") or None


def charset_from_bom(body: bytes) -> str | None:
    """Return the encoding indicated by a byte-order mark, if present."""
    for mark, encoding in _BOMS:
        if body.startswith(mark):
            return encoding
    return None


def is_known_encoding(name: str) -> bool:
    """Return whether Python can decode using ``name``."""
    try:
        codecs.lookup(name)
    except LookupError:
        return False
    return True


def detect_encoding(body: bytes, content_type: str | None) -> str:
    """Return the encoding to decode ``body`` with.

    Sources are consulted in the order the crawler trusts them:

    1. The ``Content-Type`` charset — the server's explicit statement.
    2. A ``<meta>`` declaration — the document's own statement.
    3. A byte-order mark.
    4. UTF-8.

    A name Python cannot look up is skipped rather than trusted, so a typo
    in a header does not stop a page being read.
    """
    for source, candidate in (
        ("content-type", charset_from_content_type(content_type)),
        ("meta", charset_from_meta(body)),
        ("bom", charset_from_bom(body)),
    ):
        if candidate is None:
            continue
        if is_known_encoding(candidate):
            return candidate
        _logger.debug(
            "ignoring unknown encoding",
            extra={"source": source, "encoding": candidate},
        )
    return FALLBACK_ENCODING


def strip_bom(text: str) -> str:
    """Remove a leading byte-order mark left in decoded ``text``.

    A BOM survives decoding whenever the winning encoding was chosen by a
    header rather than by the mark itself — ``utf-8`` keeps it where
    ``utf-8-sig`` would have consumed it. Left in place it becomes a stray
    character at the front of the document, which upsets tag matching.
    """
    return text.removeprefix("﻿")


def decode_body(body: bytes, content_type: str | None) -> tuple[str, str]:
    """Decode ``body``, returning the text and the encoding actually used.

    Decoding failures are never passed over in silence. The detected
    encoding is tried strictly first; if that fails the fallback is tried
    strictly; only then are undecodable bytes replaced, and that outcome is
    logged with the byte count so a systematically mis-declared site is
    visible rather than quietly producing damaged text.
    """
    detected = detect_encoding(body, content_type)
    for encoding in (detected, FALLBACK_ENCODING):
        try:
            return strip_bom(body.decode(encoding)), encoding
        except (UnicodeDecodeError, LookupError) as error:
            _logger.warning(
                "strict decode failed",
                extra={
                    "encoding": encoding,
                    "error": type(error).__name__,
                    "detail": str(error),
                },
            )

    text = body.decode(detected, errors="replace")
    _logger.warning(
        "decoded with replacement characters",
        extra={
            "encoding": detected,
            "replacements": text.count("�"),
            "body_bytes": len(body),
        },
    )
    return strip_bom(text), detected
