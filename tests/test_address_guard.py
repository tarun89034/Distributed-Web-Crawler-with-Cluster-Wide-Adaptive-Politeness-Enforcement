"""SSRF protection — refusing to connect to addresses a crawler must not reach.

A crawler's frontier is filled from page content, so "which address does this
URL reach?" is a question an attacker gets to influence. Without a guard, one
published link turns the crawler into a request proxy onto the network it runs
in: a cloud metadata endpoint, a sibling container, its own coordination
store.

Four groups: the classification itself, the guard over literal addresses, the
resolver that covers hostnames, and the boundaries this must not have moved.

**The two halves are both necessary and neither is sufficient.** aiohttp
short-circuits resolution for a host that is already a literal address, so the
resolver never sees `http://127.0.0.1/`; and the fetcher's literal check
cannot see what a *name* resolves to. Tests here assert both halves and the
seam between them.
"""

import ast
import socket
from pathlib import Path

import pytest
from aiohttp.abc import AbstractResolver, ResolveResult

from crawler.core.config import HttpConfig
from crawler.core.exceptions import BlockedAddressError, NetworkError
from crawler.core.value_objects import URL
from crawler.infrastructure.http import AddressGuard, GuardedResolver, build_resolver
from crawler.infrastructure.http.address_guard import (
    REASON_LINK_LOCAL,
    REASON_LOOPBACK,
    REASON_MULTICAST,
    REASON_PRIVATE,
    REASON_UNSPECIFIED,
    forbidden_reason,
)

#: The address that makes this a security control rather than hygiene: an AWS
#: or GCP instance's credentials, one published link away.
CLOUD_METADATA = "169.254.169.254"


class _StubResolver(AbstractResolver):
    """Returns whatever a test says a name resolves to."""

    def __init__(self, *addresses: str) -> None:
        self._addresses = addresses
        self.closed = False

    async def resolve(
        self, host: str, port: int = 0, family: socket.AddressFamily = socket.AF_INET
    ) -> list[ResolveResult]:
        return [
            {
                "hostname": host,
                "host": address,
                "port": port,
                "family": family,
                "proto": 0,
                "flags": 0,
            }
            for address in self._addresses
        ]

    async def close(self) -> None:
        self.closed = True


# ---------------------------------------------------------------------------
# 1. Classification — what counts as an address the crawler must not reach
# ---------------------------------------------------------------------------


class TestClassification:
    """`ipaddress.is_global` decides; the named checks only explain."""

    @pytest.mark.parametrize(
        ("literal", "reason"),
        [
            ("127.0.0.1", REASON_LOOPBACK),
            ("127.255.255.254", REASON_LOOPBACK),
            ("::1", REASON_LOOPBACK),
            ("10.0.0.1", REASON_PRIVATE),
            ("172.16.0.1", REASON_PRIVATE),
            ("172.31.255.254", REASON_PRIVATE),
            ("192.168.1.1", REASON_PRIVATE),
            ("fd00::1", REASON_PRIVATE),  # IPv6 unique-local
            ("fc00::1", REASON_PRIVATE),
            (CLOUD_METADATA, REASON_LINK_LOCAL),
            ("169.254.0.1", REASON_LINK_LOCAL),
            ("fe80::1", REASON_LINK_LOCAL),
            ("224.0.0.1", REASON_MULTICAST),
            ("ff02::1", REASON_MULTICAST),
            ("0.0.0.0", REASON_UNSPECIFIED),
            ("::", REASON_UNSPECIFIED),
        ],
    )
    def test_non_public_addresses_are_named_and_refused(self, literal: str, reason: str) -> None:
        assert forbidden_reason(literal) == reason

    @pytest.mark.parametrize(
        "literal",
        [
            "93.184.216.34",  # example.com
            "8.8.8.8",
            "1.1.1.1",
            "2606:2800:220:1:248:1893:25c8:1946",
        ],
    )
    def test_public_addresses_are_permitted(self, literal: str) -> None:
        assert forbidden_reason(literal) is None

    def test_a_hostname_is_not_judged_here(self) -> None:
        """A name has not been resolved yet, so this cannot answer for it."""
        assert forbidden_reason("example.com") is None
        assert forbidden_reason("localhost") is None

    @pytest.mark.parametrize(
        "literal",
        ["::ffff:127.0.0.1", "::ffff:10.0.0.1", "::ffff:169.254.169.254"],
    )
    def test_ipv4_mapped_ipv6_cannot_smuggle_an_address(self, literal: str) -> None:
        """`::ffff:127.0.0.1` reaches the IPv4 loopback.

        `is_loopback` on the un-unwrapped IPv6 form is False, so a guard that
        skipped the unwrapping would accept the loopback spelled this way.
        """
        assert forbidden_reason(literal) is not None

    def test_a_zone_index_is_stripped(self) -> None:
        assert forbidden_reason("fe80::1%eth0") == REASON_LINK_LOCAL

    def test_brackets_are_stripped(self) -> None:
        assert forbidden_reason("[::1]") == REASON_LOOPBACK


# ---------------------------------------------------------------------------
# 2. The guard over literal addresses — what the resolver never sees
# ---------------------------------------------------------------------------


class TestLiteralGuard:
    """aiohttp resolves literal-address hosts by not resolving them."""

    def test_a_loopback_url_is_refused(self) -> None:
        with pytest.raises(BlockedAddressError) as raised:
            AddressGuard().check_url(URL("http://127.0.0.1:9101/metrics"))
        assert "loopback" in str(raised.value)

    def test_the_cloud_metadata_endpoint_is_refused(self) -> None:
        with pytest.raises(BlockedAddressError):
            AddressGuard().check_url(URL(f"http://{CLOUD_METADATA}/latest/meta-data/"))

    def test_a_public_url_passes(self) -> None:
        AddressGuard().check_url(URL("https://93.184.216.34/"))

    def test_a_hostname_url_passes_here(self) -> None:
        """Judged by the resolver instead, not by this half."""
        AddressGuard().check_url(URL("https://example.com/"))

    def test_a_disabled_guard_permits_everything(self) -> None:
        guard = AddressGuard(allow_private=True)
        guard.check_url(URL("http://127.0.0.1/"))
        guard.check_literal("10.0.0.1")
        assert not guard.enabled

    def test_a_blocked_address_is_a_network_error(self) -> None:
        """So every existing failure path treats it as a failed fetch."""
        assert issubclass(BlockedAddressError, NetworkError)


# ---------------------------------------------------------------------------
# 3. The resolver — what a *name* resolves to
# ---------------------------------------------------------------------------


class TestGuardedResolver:
    """The half that survives a redirect, because the connector resolves every hop."""

    async def test_a_name_resolving_to_loopback_is_refused(self) -> None:
        """The attack a URL-text check cannot see.

        `evil.example` with an A record of 127.0.0.1 is a perfectly ordinary
        DNS configuration and an SSRF vector.
        """
        resolver = GuardedResolver(_StubResolver("127.0.0.1"), AddressGuard())
        with pytest.raises(BlockedAddressError):
            await resolver.resolve("evil.example", 80)

    async def test_a_name_resolving_to_metadata_is_refused(self) -> None:
        resolver = GuardedResolver(_StubResolver(CLOUD_METADATA), AddressGuard())
        with pytest.raises(BlockedAddressError):
            await resolver.resolve("metadata.example", 80)

    async def test_a_public_name_resolves_normally(self) -> None:
        resolver = GuardedResolver(_StubResolver("93.184.216.34"), AddressGuard())
        assert len(await resolver.resolve("example.com", 80)) == 1

    async def test_a_mixed_resolution_keeps_only_the_public_addresses(self) -> None:
        """A host with a public and an internal interface is a real deployment.

        Refusing it entirely would block a legitimate site because of an
        address the crawler was never going to use.
        """
        resolver = GuardedResolver(_StubResolver("10.0.0.5", "93.184.216.34"), AddressGuard())
        results = await resolver.resolve("example.com", 80)
        assert [entry["host"] for entry in results] == ["93.184.216.34"]

    async def test_a_disabled_guard_passes_everything_through(self) -> None:
        resolver = GuardedResolver(_StubResolver("127.0.0.1"), AddressGuard(allow_private=True))
        assert len(await resolver.resolve("localhost", 80)) == 1

    async def test_closing_releases_the_wrapped_resolver(self) -> None:
        inner = _StubResolver("93.184.216.34")
        await GuardedResolver(inner, AddressGuard()).close()
        assert inner.closed

    def test_no_resolver_is_built_when_the_guard_is_off(self) -> None:
        """An absent guard, not a permissive one — the pattern used throughout."""
        assert build_resolver(AddressGuard(allow_private=True)) is None
        assert build_resolver(AddressGuard()) is not None


# ---------------------------------------------------------------------------
# 4. Configuration and boundaries
# ---------------------------------------------------------------------------


class TestConfiguration:
    """One switch, defaulting to the safe position."""

    def test_protection_is_on_by_default(self) -> None:
        config = HttpConfig(
            connect_timeout_seconds=1.0,
            read_timeout_seconds=1.0,
            total_timeout_seconds=1.0,
            max_redirects=3,
            max_connections=10,
            max_connections_per_host=2,
            max_response_bytes=1024,
            accept="text/html",
            accept_language="en",
        )
        assert config.allow_private_addresses is False
        assert AddressGuard(allow_private=config.allow_private_addresses).enabled

    def test_the_environment_variable_turns_it_off(self) -> None:
        from crawler.core.config import ConfigLoader, MappingConfigSource

        loaded = ConfigLoader(
            MappingConfigSource({"CRAWLER_HTTP_ALLOW_PRIVATE_ADDRESSES": "true"})
        ).load()
        assert loaded.http.allow_private_addresses is True

    def test_the_default_loads_as_protected(self) -> None:
        from crawler.core.config import ConfigLoader, MappingConfigSource

        assert ConfigLoader(MappingConfigSource({})).load().http.allow_private_addresses is False


class TestArchitecture:
    """The guard lives in the HTTP layer, and nowhere else."""

    def test_no_application_service_names_the_guard(self) -> None:
        """SSRF is a transport concern; an application service deciding which
        address may be dialled would be infrastructure policy in the wrong
        layer."""
        import crawler.application as application

        root = Path(application.__file__).parent
        for path in root.rglob("*.py"):
            source = path.read_text(encoding="utf-8")
            for forbidden in ("AddressGuard", "forbidden_reason", "ipaddress"):
                assert forbidden not in source, f"{path.name} names {forbidden!r}"

    def test_the_core_never_imports_the_guard(self) -> None:
        import crawler.core as core

        root = Path(core.__file__).parent
        for path in root.rglob("*.py"):
            assert "AddressGuard" not in path.read_text(encoding="utf-8"), path.name

    def test_the_address_rules_live_in_one_module(self) -> None:
        """`ipaddress` is imported in exactly one place, so there is one answer."""
        import crawler as package

        root = Path(package.__file__).parent
        importers = [
            path.name
            for path in root.rglob("*.py")
            if "import ipaddress" in path.read_text(encoding="utf-8")
        ]
        assert importers == ["address_guard.py"]

    def test_a_blocked_address_is_never_retried(self) -> None:
        """Retrying a refusal spends the whole budget reaching the same answer."""
        from crawler.infrastructure.scheduling.retry import _PERMANENT_ERRORS

        assert BlockedAddressError in _PERMANENT_ERRORS

    def test_a_blocked_address_does_not_slow_the_site_down(self) -> None:
        """It is this crawler's refusal, not evidence about the host's capacity."""
        from crawler.core.domain import RateOutcome
        from crawler.infrastructure.scheduling.rate_feedback import _outcome_for_error

        assert _outcome_for_error(BlockedAddressError("refused")) is RateOutcome.CLIENT_ERROR

    def test_the_guard_holds_no_state(self) -> None:
        """No cache to poison, and no ordering to reason about."""
        assert AddressGuard.__slots__ == ("_enabled",)

    def test_the_fetcher_checks_before_it_reads_a_body(self) -> None:
        """A refusal must cost headers, not a download."""
        from crawler.infrastructure.http import fetcher

        tree = ast.parse(Path(fetcher.__file__).read_text(encoding="utf-8"))
        body = ast.unparse(tree)
        guard_at = body.index("check_literal")
        read_at = body.index("_read_body(response")
        assert guard_at < read_at, "the body is read before the hop is checked"
