"""Refusing to connect to addresses a crawler has no business reaching.

A crawler's frontier is filled from page content, and page content is written
by whoever runs the site. That makes "which address does this URL reach?" an
**attacker-influenced** question, and answering it carelessly turns the
crawler into a request proxy onto the network it runs in. The canonical
example is a link to ``http://169.254.169.254/latest/meta-data/`` — a cloud
instance's credentials, fetched by the crawler, on behalf of a stranger — but
a link to ``http://redis:6379/`` or ``http://127.0.0.1:9101/metrics`` in the
shipped compose topology is the same class of mistake with a shorter blast
radius.

``docs/PRD.md`` SR-004 already scopes the product to *publicly accessible*
resources. This module is what makes that a property of the software rather
than a sentence in a document.

Where the check has to live
---------------------------
**On the resolved address, not the URL string.** ``http://localhost/`` and
``http://127.0.0.1/`` and ``http://myhost.attacker.example/`` (an A record
pointing at ``127.0.0.1``) are the same request, and only the last of the
three is invisible to a check on the text. So the guard runs where a name
becomes an address:

- :class:`GuardedResolver` wraps the resolver aiohttp's connector uses, which
  is consulted for every **hostname**, on the first hop and on every redirect.
- :func:`check_url` covers hosts that are already **literal addresses**, which
  aiohttp resolves by short-circuiting the resolver entirely. The fetcher
  calls it before the request and again for every hop the response records.

Neither alone is sufficient, which is why both exist.

What is refused
---------------
Everything that is not *globally routable*, which is a broader and more
useful rule than a list of ranges: loopback, RFC 1918 private space,
link-local (including the cloud metadata address), multicast, the unspecified
address, unique-local IPv6, and the reserved blocks. ``ipaddress.is_global``
is the standard library's answer to exactly this question, and reimplementing
it by hand would be a second, worse answer that drifts.

IPv4-mapped IPv6 (``::ffff:127.0.0.1``) is unwrapped before the test, because
it addresses the IPv4 host and a check that missed it would be a bypass
spelled in a different notation.

Turning it off
--------------
``CRAWLER_HTTP_ALLOW_PRIVATE_ADDRESSES=true`` disables the guard entirely, for
the deployment that is *deliberately* crawling its own network — an intranet
index, or this project's own test suite against a local server. It is off by
default, and the default is the safe one, because the deployment that needs
the other setting knows it and the deployment that does not should never
discover it by being exploited.
"""

import ipaddress
import socket
from typing import Final, final

import aiohttp
from aiohttp.abc import AbstractResolver, ResolveResult

from crawler.core.exceptions import BlockedAddressError
from crawler.core.logging import get_logger
from crawler.core.value_objects import URL

_logger = get_logger(__name__)

#: Why a particular address was refused, as a token suitable for a log field.
REASON_LOOPBACK: Final = "loopback"
REASON_PRIVATE: Final = "private"
REASON_LINK_LOCAL: Final = "link-local"
REASON_MULTICAST: Final = "multicast"
REASON_UNSPECIFIED: Final = "unspecified"
REASON_RESERVED: Final = "reserved"


def _classify(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> str | None:
    """Return why ``address`` is not publicly routable, or ``None`` if it is.

    Ordered most specific first, because the categories overlap: a loopback
    address is also private, and reporting the narrower reason is what makes
    a log line worth reading. ``is_global`` is the final authority — the named
    checks above it exist to *explain* a refusal, not to decide it.
    """
    if address.is_unspecified:
        return REASON_UNSPECIFIED
    if address.is_loopback:
        return REASON_LOOPBACK
    if address.is_link_local:
        return REASON_LINK_LOCAL
    if address.is_multicast:
        return REASON_MULTICAST
    if address.is_private:
        # Covers RFC 1918 and IPv6 unique-local (fc00::/7), which Python
        # reports as private rather than under a name of its own.
        return REASON_PRIVATE
    if not address.is_global:
        return REASON_RESERVED
    return None


def forbidden_reason(literal: str) -> str | None:
    """Return why ``literal`` may not be connected to, or ``None``.

    ``None`` for anything that is not an IP address at all: a hostname has
    not been resolved yet and cannot be judged here. That is the resolver's
    job, and returning "allowed" for a name would be the wrong answer only if
    a caller mistook this for the whole guard.
    """
    try:
        address = ipaddress.ip_address(_unwrap(literal))
    except ValueError:
        return None
    return _classify(address)


def _unwrap(literal: str) -> str:
    """Return ``literal`` with an IPv4-mapped IPv6 wrapper removed.

    ``::ffff:127.0.0.1`` addresses the IPv4 loopback, and ``is_loopback`` on
    the IPv6 form is ``False``. Unwrapping first is what stops the mapped
    notation being a way to spell an address the guard would otherwise refuse.
    A zone index (``%eth0``) is dropped for the same reason.
    """
    candidate = literal.strip().strip("[]").partition("%")[0]
    try:
        parsed = ipaddress.ip_address(candidate)
    except ValueError:
        return candidate
    if isinstance(parsed, ipaddress.IPv6Address) and parsed.ipv4_mapped is not None:
        return str(parsed.ipv4_mapped)
    return candidate


@final
class AddressGuard:
    """Decides whether the crawler may connect to a given address or URL.

    Stateless and pure apart from the one configuration flag it holds, for the
    same reason the canonical policy is: a security boundary should be
    checkable by reading it, with no cache to poison and no ordering to
    reason about.
    """

    __slots__ = ("_enabled",)

    def __init__(self, *, allow_private: bool = False) -> None:
        """Initialise the guard.

        Args:
            allow_private: When ``True`` the guard permits everything, which
                is what ``CRAWLER_HTTP_ALLOW_PRIVATE_ADDRESSES=true`` produces.
                Deliberately a single flag rather than a list of permitted
                ranges: an operator crawling their own network wants the guard
                gone, and a partial exemption is a boundary with a shape
                nobody can hold in their head.
        """
        self._enabled = not allow_private

    @property
    def enabled(self) -> bool:
        """Whether the guard is refusing anything."""
        return self._enabled

    def check_literal(self, host: str) -> None:
        """Raise if ``host`` is a literal address the crawler must not reach.

        A no-op for hostnames, which :class:`GuardedResolver` handles instead.

        Raises:
            BlockedAddressError: If ``host`` is a forbidden literal address.
        """
        if not self._enabled:
            return
        reason = forbidden_reason(host)
        if reason is not None:
            raise BlockedAddressError(f"refusing to connect to {host} ({reason} address)")

    def check_url(self, url: URL) -> None:
        """Raise if ``url``'s host is a literal address the crawler must not reach.

        Raises:
            BlockedAddressError: If the host is a forbidden literal address.
        """
        if not self._enabled:
            return
        reason = forbidden_reason(url.host)
        if reason is not None:
            _logger.warning(
                "refusing to fetch a non-public address",
                extra={"url": url.value, "host": url.host, "reason": reason},
            )
            raise BlockedAddressError(
                f"refusing to fetch {url.value}: {url.host} is a {reason} address"
            )

    def __repr__(self) -> str:
        return f"AddressGuard(enabled={self._enabled})"


@final
class GuardedResolver(AbstractResolver):
    """A resolver that refuses to hand back a non-public address.

    Wraps whichever resolver aiohttp would have used and filters its answers.
    Sitting here rather than in the fetcher is what makes the guard survive a
    redirect: the connector resolves every hop, so every hop is checked
    without the fetcher having to know that redirects exist.

    A name that resolves *only* to forbidden addresses is refused. A name that
    resolves to a mixture keeps the public ones — that is a real configuration
    for a host with both a public and an internal interface, and refusing it
    entirely would block a legitimate site because of an address the crawler
    was never going to use.
    """

    __slots__ = ("_guard", "_inner")

    def __init__(self, inner: AbstractResolver | None, guard: AddressGuard) -> None:
        """Wrap ``inner``, filtering its results through ``guard``.

        ``None`` defers building aiohttp's own resolver until the first
        resolution, which is the only place a running event loop is
        guaranteed. ``ThreadedResolver`` demands one in its constructor, and
        the session is assembled at the composition root — which may be
        synchronous. Constructing it eagerly would make a guarded node fail to
        build while an unguarded one built fine, which is the worst possible
        way for a security default to be discovered.
        """
        self._inner = inner
        self._guard = guard

    @property
    def _resolver(self) -> AbstractResolver:
        """The wrapped resolver, built on first use."""
        if self._inner is None:
            self._inner = aiohttp.ThreadedResolver()
        return self._inner

    async def resolve(
        self, host: str, port: int = 0, family: socket.AddressFamily = socket.AF_INET
    ) -> list[ResolveResult]:
        """Resolve ``host`` and drop every address the guard refuses.

        Raises:
            BlockedAddressError: If every address resolved is forbidden. An
                ``OSError`` subclass would have been dressed up by aiohttp as
                a generic connection failure, and an operator seeing "cannot
                connect" for a name that resolves perfectly well has been told
                the wrong thing.
        """
        resolved = await self._resolver.resolve(host, port, family)
        if not self._guard.enabled:
            return resolved

        permitted: list[ResolveResult] = []
        refused: dict[str, str] = {}
        for entry in resolved:
            reason = forbidden_reason(entry["host"])
            if reason is None:
                permitted.append(entry)
            else:
                refused[entry["host"]] = reason

        if refused and not permitted:
            _logger.warning(
                "refusing to connect: name resolves only to non-public addresses",
                extra={"host": host, "addresses": refused},
            )
            raise BlockedAddressError(
                f"refusing to connect to {host}: it resolves only to non-public "
                f"address(es) {sorted(refused)}"
            )
        if refused:
            _logger.info(
                "dropped non-public addresses from a resolution",
                extra={"host": host, "dropped": refused, "kept": len(permitted)},
            )
        return permitted

    async def close(self) -> None:
        """Release the wrapped resolver, if one was ever built."""
        if self._inner is not None:
            await self._inner.close()

    def __repr__(self) -> str:
        built = type(self._inner).__name__ if self._inner is not None else "unbuilt"
        return f"GuardedResolver(inner={built})"


def build_resolver(guard: AddressGuard) -> AbstractResolver | None:
    """Return the resolver aiohttp's connector should use, or ``None``.

    ``None`` when the guard is disabled, so a node that has opted out gets
    aiohttp's own default with nothing wrapped around it — the
    absent-collaborator pattern the rest of the codebase uses, and the reason
    a disabled guard cannot be a guard that quietly says yes.
    """
    if not guard.enabled:
        return None
    return GuardedResolver(None, guard)
