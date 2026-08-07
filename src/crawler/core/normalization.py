"""URL normalisation.

Normalisation decides when two URL strings name the *same* resource. It runs
before a URL enters the pipeline, so ownership, queueing, duplicate detection,
and canonical-claim comparison all operate on one canonical form.

The rules below are deliberately conservative. Every transformation applied
here is one that cannot change which resource is addressed; anything that
*might* change it is left alone and listed under "deliberately not done".

Applied rules
-------------
1. **Scheme lower-cased.** ``HTTP://`` and ``http://`` are the same scheme
   (RFC 3986 §3.1 defines schemes as case-insensitive).
2. **Host lower-cased.** DNS names are case-insensitive, so ``EXAMPLE.com``
   and ``example.com`` are one host. Internationalised names are expected in
   punycode already.
3. **Default port removed.** ``:80`` on ``http`` and ``:443`` on ``https``
   are implied; a non-default port is kept, because it addresses a different
   endpoint.
4. **Fragment removed.** ``#section`` is resolved by the client and never
   sent to the server, so two URLs differing only by fragment fetch byte-
   identical responses.
5. **Query preserved exactly.** Parameter order and encoding are kept
   verbatim: ``?a=1&b=2`` and ``?b=2&a=1`` are *not* merged, because plenty
   of servers treat them differently, and reordering would risk conflating
   two genuinely different pages.
6. **Empty path becomes ``/``.** ``http://example.com`` and
   ``http://example.com/`` address the same resource; the origin form of the
   request is ``/`` either way.
7. **Userinfo preserved.** Credentials are carried through untouched rather
   than silently stripped, since removing them would change what the request
   is authorised to fetch.

Deliberately not done
---------------------
- **Trailing slashes elsewhere are untouched.** ``/a`` and ``/a/`` are
  frequently *different* resources; collapsing them would drop pages.
- **Dot segments are not resolved.** ``/a/../b`` is left as written. Resolving
  them is a rewrite that can change which resource is addressed on servers
  that treat the path literally, and the two forms are already reconciled
  where it is safe to do so: ``urljoin`` resolves them when a relative link is
  made absolute during parsing.
- **No case folding of the path.** Paths are case-sensitive on most servers.
- **No percent-encoding normalisation.** Re-encoding can change meaning for
  servers that decode loosely.

Normalisation is idempotent: ``normalize_url(normalize_url(u)) ==
normalize_url(u)``.
"""

from typing import Final
from urllib.parse import urlsplit, urlunsplit

from crawler.core.exceptions import ValidationError
from crawler.core.value_objects import URL

#: Ports implied by their scheme, and therefore redundant in a URL.
DEFAULT_PORTS: Final[dict[str, int]] = {"http": 80, "https": 443}


def normalize_url(url: URL) -> URL:
    """Return the canonical form of ``url``.

    See the module docstring for the exact rules applied.

    Raises:
        ValidationError: If the URL carries a malformed port, or if the
            normalised result is not itself a valid URL.
    """
    parts = urlsplit(url.value)

    scheme = parts.scheme.lower()
    host = (parts.hostname or "").lower()
    if not host:
        raise ValidationError(f"cannot normalize url without a host: {url.value!r}")

    try:
        port = parts.port
    except ValueError as exc:
        raise ValidationError(f"invalid port in url {url.value!r}: {exc}") from exc

    netloc = host
    if port is not None and port != DEFAULT_PORTS.get(scheme):
        netloc = f"{netloc}:{port}"
    if parts.username is not None:
        credentials = parts.username
        if parts.password is not None:
            credentials = f"{credentials}:{parts.password}"
        netloc = f"{credentials}@{netloc}"

    path = parts.path or "/"

    # Fragment dropped by passing an empty string as the final component.
    normalized = urlunsplit((scheme, netloc, path, parts.query, ""))
    return URL(normalized)
