"""Robots Exclusion Protocol: reading ``robots.txt``, and obeying it.

Implements the :class:`~crawler.core.interfaces.RobotsPolicy` port. Three
pieces, each doing one thing:

- :class:`RobotsTxtParser` turns the published text into
  :class:`~crawler.core.models.RobotsRules`. Extraction, and nothing else — it
  is to ``robots.txt`` what ``BeautifulSoupParser`` is to HTML, and forms no
  more opinion about a ``Disallow`` than that one forms about a link.
- :class:`RobotsMatcher` decides which rule governs a path. This is RFC 9309's
  matching algorithm, and it lives here for the reason consistent hashing and
  the token bucket do: an algorithm is an implementation detail behind a port,
  not a business rule.
- :class:`CachingRobotsPolicy` answers the port's question, holding what it
  retrieves so that the overwhelming majority of answers cost no I/O.

**Nothing here decides when a URL is fetched**, only whether it may be. The
``Crawl-delay`` a host publishes is reported outward as part of the verdict and
enforced by the politeness controller, which already owns every other reason a
domain waits. Two things timing dispatch would be two answers to one question.
"""

import asyncio
import re
from collections import OrderedDict
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Final, final
from urllib.parse import urlsplit

from crawler.core.clock import Clock, system_clock
from crawler.core.config import CrawlerConfig, RobotsConfig
from crawler.core.domain import RobotsStatus
from crawler.core.events import RobotsRetrieved
from crawler.core.exceptions import CrawlerError
from crawler.core.interfaces import Fetcher
from crawler.core.logging import get_logger
from crawler.core.models import (
    REASON_DISALLOWED,
    REASON_UNREACHABLE,
    FetchContext,
    FetchResult,
    RobotsRule,
    RobotsRules,
    RobotsSnapshot,
    RobotsVerdict,
)
from crawler.core.value_objects import URL

_logger = get_logger(__name__)

#: The path ``robots.txt`` is published at. Fixed by RFC 9309 §2.3.
ROBOTS_PATH: Final = "/robots.txt"

#: Group heading matching every crawler that has no group of its own.
WILDCARD_AGENT: Final = "*"

#: Directives this parser understands. Everything else in a ``robots.txt`` —
#: ``Sitemap``, ``Host``, vendor extensions — is ignored rather than rejected,
#: because a file is entitled to contain instructions addressed to somebody
#: else and refusing to read it over one would obey none of it.
_DISALLOW: Final = "disallow"
_ALLOW: Final = "allow"
_USER_AGENT: Final = "user-agent"
_CRAWL_DELAY: Final = "crawl-delay"

#: Ports that are implied by their scheme, and so must not appear in an origin
#: — otherwise ``https://example.com`` and ``https://example.com:443`` would be
#: two cache entries for one file.
_DEFAULT_PORTS: Final = {"http": 80, "https": 443}

#: Longest a ``Crawl-delay`` is honoured. A host asking for a day between
#: requests has effectively asked not to be crawled, and holding a domain for
#: that long silently is worse than declining the instruction visibly: the
#: queue fills with work nothing will ever release. Capped rather than ignored,
#: so an implausible value still slows the crawler right down.
MAX_CRAWL_DELAY_SECONDS: Final = 300.0


def origin_of(url: URL) -> str:
    """Return the origin ``url`` belongs to — ``https://example.com:8443``.

    The unit ``robots.txt`` is published per, which is deliberately **not** the
    unit of ownership. One host may serve both an ``http`` and an ``https``
    origin with different rules in each, while the ring keys on the host alone
    and sends both to the same node. Caching per origin therefore costs a node
    at most two entries per host it owns and never sends it a file that was
    meant for a different port.

    Default ports are dropped, so the two spellings of one origin agree.
    """
    parts = urlsplit(url.value)
    host = parts.hostname or ""
    scheme = parts.scheme
    port = parts.port
    if port is None or _DEFAULT_PORTS.get(scheme) == port:
        return f"{scheme}://{host}"
    return f"{scheme}://{host}:{port}"


def robots_url_for(origin: str) -> URL:
    """Return the URL ``robots.txt`` is published at for ``origin``."""
    return URL(f"{origin}{ROBOTS_PATH}")


def path_of(url: URL) -> str:
    """Return the part of ``url`` a rule is matched against.

    Path *and* query, per RFC 9309 §2.2.2: ``Disallow: /search?q=`` is a rule a
    site is entitled to write, and matching the path alone would silently
    ignore it. The fragment is absent by the time a URL reaches here —
    normalisation strips it — and would be excluded anyway, since a server
    never sees one.

    An empty path is reported as ``/``, which is what the server will be asked
    for and therefore what a rule should be matched against.
    """
    parts = urlsplit(url.value)
    path = parts.path or "/"
    return f"{path}?{parts.query}" if parts.query else path


def product_token(user_agent: str) -> str:
    """Return the name a ``robots.txt`` group would address this crawler by.

    ``DistributedCrawler/1.0 (+https://example.com/bot)`` yields
    ``distributedcrawler``. Sites write the product name without the version,
    since the version changes and the instruction is not meant to expire with
    it, so matching on the full header would miss every group addressed to us.
    """
    head = user_agent.strip().split()[0] if user_agent.strip() else ""
    return head.split("/", 1)[0].lower()


@dataclass(slots=True)
class _Group:
    """Rules accumulating under one or more ``User-agent`` headings."""

    rules: list[RobotsRule] = field(default_factory=list)
    crawl_delay_seconds: float | None = None


@final
class RobotsTxtParser:
    """Turns a published ``robots.txt`` into the rules that apply to us.

    Group selection happens **here**, once, rather than at every evaluation:
    the parser is constructed knowing which crawler it is reading for, and what
    it returns is already narrowed to the lines addressed to that crawler.
    Nothing downstream has to re-decide whose rules it is holding.

    Malformed input is ignored line by line rather than rejected wholesale. A
    ``robots.txt`` is written by hand far more often than it is generated, and
    a crawler that discarded a whole file over one typo would obey none of the
    rules the site got right — the opposite of what the site asked for.
    """

    __slots__ = ("_token",)

    def __init__(self, user_agent: str) -> None:
        """Initialise the parser for the crawler identified by ``user_agent``."""
        self._token = product_token(user_agent)

    @property
    def token(self) -> str:
        """The product token groups are matched against."""
        return self._token

    def parse(
        self,
        text: str,
        *,
        origin: str,
        fetched_at: datetime,
        expires_at: datetime,
    ) -> RobotsRules:
        """Return the rules in ``text`` that apply to this crawler."""
        groups = self._collect(text)
        chosen = self._select(groups)
        return RobotsRules(
            origin=origin,
            status=RobotsStatus.FETCHED,
            rules=tuple(chosen.rules),
            crawl_delay_seconds=chosen.crawl_delay_seconds,
            fetched_at=fetched_at,
            expires_at=expires_at,
        )

    def _collect(self, text: str) -> dict[str, _Group]:
        """Return every group in ``text``, keyed by lower-cased agent name.

        ``starting`` is what makes consecutive headings share a group: a run of
        ``User-agent`` lines addresses one set of rules to several crawlers,
        and the run ends at the first rule line. A heading after that begins a
        new group, even without a blank line between them — blank lines are
        conventional, not structural, and files that omit them are common.
        """
        groups: dict[str, _Group] = {}
        current: list[str] = []
        starting = False
        for line in text.splitlines():
            field_name, value = _split(line)
            if field_name is None:
                continue
            if field_name == _USER_AGENT:
                if not starting:
                    current = []
                    starting = True
                agent = value.lower()
                if agent:
                    current.append(agent)
                    groups.setdefault(agent, _Group())
                continue
            if not current:
                # A rule before any heading is addressed to nobody. Ignored
                # rather than assumed to mean `*`, which would let a stray
                # first line silently restrict every crawler.
                continue
            starting = False
            self._apply(field_name, value, [groups[agent] for agent in current])
        return groups

    @staticmethod
    def _apply(field_name: str, value: str, groups: Sequence[_Group]) -> None:
        """Record one rule line into every group currently being defined."""
        if field_name in (_DISALLOW, _ALLOW):
            if not value:
                # `Disallow:` with nothing after it is the documented way to
                # say "nothing is disallowed". It is the *absence* of a rule,
                # not a rule matching everything, and adding one would invert
                # the meaning of the commonest line in the format.
                return
            rule = RobotsRule(pattern=_normalise_pattern(value), allow=field_name == _ALLOW)
            for group in groups:
                group.rules.append(rule)
            return
        if field_name == _CRAWL_DELAY:
            delay = _parse_delay(value)
            if delay is None:
                return
            for group in groups:
                group.crawl_delay_seconds = delay

    def _select(self, groups: dict[str, _Group]) -> _Group:
        """Return the group addressed to this crawler, or the wildcard.

        Exact match on the product token first, the wildcard second, and an
        empty group when the file addresses neither. Deliberately not a
        substring or prefix search: ``badbot`` must not capture the rules
        written for ``bot``, and a crawler quietly obeying somebody else's
        restrictions is as wrong as one ignoring its own.
        """
        chosen = groups.get(self._token)
        if chosen is not None:
            return chosen
        return groups.get(WILDCARD_AGENT, _Group())


@final
class RobotsMatcher:
    """Decides which rule governs a path, by RFC 9309's precedence.

    Patterns are compiled once, when a host's rules are first held, and reused
    for every URL on that host until they expire. That matters because this
    runs on the dispatch path: a crawl of ten thousand pages on one site
    compiles its patterns once and matches them ten thousand times.

    Literal patterns — the great majority — are matched with ``str.startswith``
    and never become a regular expression at all.
    """

    __slots__ = ("_matchers", "_rules")

    def __init__(self, rules: Sequence[RobotsRule]) -> None:
        """Compile ``rules`` for repeated matching."""
        self._rules = tuple(rules)
        self._matchers = tuple(_compile(rule.pattern) for rule in self._rules)

    @property
    def rule_count(self) -> int:
        """How many rules are compiled."""
        return len(self._rules)

    def governing(self, path: str) -> RobotsRule | None:
        """Return the rule deciding ``path``, or ``None`` if none applies.

        The most specific match wins, measured in characters of the pattern,
        and ``Allow`` beats ``Disallow`` at equal length. That ordering is what
        lets a site write ``Disallow: /admin`` beside ``Allow: /admin/public``
        and have both mean what they look like.
        """
        best: RobotsRule | None = None
        best_key: tuple[int, int] | None = None
        for rule, matches in zip(self._rules, self._matchers, strict=True):
            if not matches(path):
                continue
            key = (rule.specificity, 1 if rule.allow else 0)
            if best_key is None or key > best_key:
                best_key, best = key, rule
        return best

    def allows(self, path: str) -> bool:
        """Return whether ``path`` may be fetched under these rules.

        A path no rule mentions is permitted. That is the protocol's default
        and the only safe one: ``robots.txt`` is a list of exclusions, so
        silence means consent by construction.
        """
        governing = self.governing(path)
        return governing is None or governing.allow


#: Tests whether one path is matched by one pattern.
type PatternTest = Callable[[str], bool]


def _compile(pattern: str) -> PatternTest:
    """Return a test for whether a path is matched by ``pattern``.

    Three shapes, cheapest first. Only a pattern containing ``*`` becomes a
    regular expression; a plain prefix — which is what nearly every rule on the
    web is — stays a ``str.startswith``, and an anchored literal a comparison.

    ``$`` anchors only at the end of a pattern. One in the middle is an
    ordinary character, and ``re.escape`` keeps it that way.
    """
    anchored = pattern.endswith("$")
    body = pattern[:-1] if anchored else pattern
    if "*" not in body:
        if anchored:
            return lambda path: path == body
        return lambda path: path.startswith(body)
    literals = ".*".join(re.escape(part) for part in body.split("*"))
    expression = re.compile(f"^{literals}$" if anchored else f"^{literals}")
    return lambda path: expression.match(path) is not None


@dataclass(frozen=True, slots=True)
class _Held:
    """One origin's rules, with the matcher compiled from them.

    The two are kept together because they must not disagree: a matcher built
    from one ruleset and stored beside another would answer questions about a
    file the verdict then names wrongly.
    """

    rules: RobotsRules
    matcher: RobotsMatcher


@final
class CachingRobotsPolicy:
    """Answers whether a URL may be fetched, holding what it retrieves.

    Implements :class:`~crawler.core.interfaces.RobotsPolicy`.

    **One retrieval per origin per TTL, however many workers ask at once.**
    The first caller to find nothing held issues the request; every other
    caller for that origin waits on the same one rather than starting a second.
    Without that, a node coming up with thirty-two workers and a frontier full
    of one host would open thirty-two connections to fetch one small file — the
    exact behaviour the protocol exists to prevent, performed while asking
    permission to behave well.

    **The cache is per node and holds no authority.** It is a copy of what a
    host published, expiring on its own, and nothing derives ownership,
    scheduling, or routing from it. Two nodes holding different rules for one
    origin is a transient disagreement about a file, not a split brain.

    Bounded by count and by age: the least recently used origin is dropped past
    ``cache_size``, and every entry expires after ``ttl_seconds`` whatever its
    contents. A crawl that ranges over more origins than the bound re-retrieves
    rather than growing without limit.
    """

    __slots__ = (
        "_allowed",
        "_clock",
        "_config",
        "_denied",
        "_entries",
        "_evaluations",
        "_evictions",
        "_fetch_failures",
        "_fetcher",
        "_fetches",
        "_hits",
        "_in_flight",
        "_misses",
        "_parser",
    )

    def __init__(
        self,
        fetcher: Fetcher,
        config: RobotsConfig,
        crawler: CrawlerConfig,
        *,
        clock: Clock | None = None,
    ) -> None:
        """Initialise the policy.

        Args:
            fetcher: Retrieves ``robots.txt``. The same ``Fetcher`` port the
                crawl uses, so timeouts, redirect limits, connection pooling,
                and error translation are the ones already configured — a
                second HTTP client here would be a second set of settings to
                keep agreed, and a second thing to get wrong.
            config: TTL, cache bound, size cap, and what an unreachable host
                means.
            crawler: Read only for ``user_agent``, which decides which group in
                a ``robots.txt`` addresses this crawler.
            clock: Source of the current time. Injected, never read from the
                system clock, so a test can expire a cache entry without
                waiting an hour for it.
        """
        self._fetcher = fetcher
        self._config = config
        self._clock = clock if clock is not None else system_clock
        self._parser = RobotsTxtParser(crawler.user_agent)
        self._entries: OrderedDict[str, _Held] = OrderedDict()
        self._in_flight: dict[str, asyncio.Future[_Held]] = {}
        self._evaluations = 0
        self._allowed = 0
        self._denied = 0
        self._hits = 0
        self._misses = 0
        self._fetches = 0
        self._fetch_failures = 0
        self._evictions = 0

    @property
    def user_agent_token(self) -> str:
        """The product token groups in a ``robots.txt`` are matched against."""
        return self._parser.token

    @property
    def cached_origins(self) -> int:
        """How many origins' rules are held right now."""
        return len(self._entries)

    async def evaluate(self, url: URL) -> RobotsVerdict:
        """Return whether ``url`` may be fetched, and why."""
        self._evaluations += 1
        origin = origin_of(url)
        held = self._held(origin)
        if held is not None:
            self._hits += 1
            return self._record(self._decide(url, held, from_cache=True))
        self._misses += 1
        held = await self._load(origin)
        return self._record(self._decide(url, held, from_cache=False))

    def snapshot(self) -> RobotsSnapshot:
        """Return an immutable view of what this policy has done."""
        delays: dict[str, float] = {}
        for origin, held in self._entries.items():
            delay = held.rules.crawl_delay_seconds
            if delay is not None:
                delays[origin] = delay
        return RobotsSnapshot(
            evaluations=self._evaluations,
            allowed=self._allowed,
            denied=self._denied,
            cache_hits=self._hits,
            cache_misses=self._misses,
            fetches=self._fetches,
            fetch_failures=self._fetch_failures,
            cached_origins=len(self._entries),
            evictions=self._evictions,
            crawl_delays=delays,
        )

    def rules_for(self, origin: str) -> RobotsRules | None:
        """Return the rules held for ``origin``, or ``None`` if none are.

        Inspection for the operational surface and the tests. Does not retrieve
        anything, and does not count as a cache hit — asking what a node knows
        must not change what it knows.
        """
        held = self._entries.get(origin)
        return None if held is None else held.rules

    def _held(self, origin: str) -> _Held | None:
        """Return unexpired rules for ``origin``, refreshing its LRU position."""
        held = self._entries.get(origin)
        if held is None:
            return None
        if held.rules.expired_at(self._clock()):
            del self._entries[origin]
            return None
        self._entries.move_to_end(origin)
        return held

    async def _load(self, origin: str) -> _Held:
        """Retrieve ``origin``'s rules, or join a retrieval already running.

        The dictionary check and insertion below contain no suspension point,
        so two callers cannot both conclude they are first.
        """
        pending = self._in_flight.get(origin)
        if pending is not None:
            return await pending

        future: asyncio.Future[_Held] = asyncio.get_running_loop().create_future()
        self._in_flight[origin] = future
        try:
            held = await self._retrieve(origin)
            self._remember(origin, held)
            future.set_result(held)
            return held
        finally:
            self._in_flight.pop(origin, None)
            if not future.done():
                # Only reachable if the retrieval was cancelled, which in
                # practice means shutdown — where anything waiting on this is
                # being cancelled too. Resolving the future stops a waiter that
                # is not from blocking on an answer that will never arrive.
                future.cancel()

    async def _retrieve(self, origin: str) -> _Held:
        """Fetch and parse ``origin``'s ``robots.txt``.

        Never raises. Every way a retrieval can fail ends as an
        ``UNREACHABLE`` ruleset, because what that *means* is a configured
        decision made in one place rather than an exception every caller would
        have to interpret identically.
        """
        self._fetches += 1
        now = self._clock()
        target = robots_url_for(origin)
        try:
            result = await self._fetcher.fetch(FetchContext.for_url(target, now=now))
        except CrawlerError as error:
            self._fetch_failures += 1
            _logger.warning(
                "robots.txt could not be retrieved",
                extra={
                    "origin": origin,
                    "error": type(error).__name__,
                    "detail": error.message,
                    "treated_as": self._config.on_unreachable,
                },
            )
            return self._held_for(self._absent(origin, RobotsStatus.UNREACHABLE, now))
        return self._held_for(self._interpret(origin, result, now))

    def _interpret(self, origin: str, result: FetchResult, now: datetime) -> RobotsRules:
        """Turn one response into a ruleset."""
        if result.is_success:
            rules = self._parser.parse(
                _decode(result.body, self._config.max_bytes),
                origin=origin,
                fetched_at=now,
                expires_at=now + timedelta(seconds=self._config.ttl_seconds),
            )
            self._announce(rules, content_length=result.content_length)
            return rules
        if result.is_client_error:
            # A definite answer: this host publishes no rules. Nothing is
            # restricted, and `on_unreachable` has no bearing on it.
            missing = self._absent(origin, RobotsStatus.MISSING, now)
            self._announce(missing, content_length=result.content_length)
            return missing
        self._fetch_failures += 1
        _logger.warning(
            "robots.txt is unavailable",
            extra={
                "origin": origin,
                "status_code": result.status_code,
                "treated_as": self._config.on_unreachable,
            },
        )
        return self._absent(origin, RobotsStatus.UNREACHABLE, now)

    def _announce(self, rules: RobotsRules, *, content_length: int) -> None:
        """Record that a host's rules were read, and what they said."""
        event = RobotsRetrieved(
            origin=rules.origin,
            status=rules.status,
            rule_count=rules.rule_count,
            crawl_delay_seconds=rules.crawl_delay_seconds,
            content_length=content_length,
        )
        _logger.info(
            "robots.txt read",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "origin": rules.origin,
                "status": rules.status.value,
                "rules": rules.rule_count,
                "crawl_delay_seconds": rules.crawl_delay_seconds,
                "agent": self._parser.token,
                "bytes": content_length,
            },
        )

    def _absent(self, origin: str, status: RobotsStatus, now: datetime) -> RobotsRules:
        """Return a ruleset holding no rules, recording why there are none."""
        return RobotsRules(
            origin=origin,
            status=status,
            fetched_at=now,
            expires_at=now + timedelta(seconds=self._config.ttl_seconds),
        )

    @staticmethod
    def _held_for(rules: RobotsRules) -> _Held:
        """Pair ``rules`` with a matcher compiled from them."""
        return _Held(rules=rules, matcher=RobotsMatcher(rules.rules))

    def _remember(self, origin: str, held: _Held) -> None:
        """Store ``held`` against ``origin``, evicting to stay inside the bound."""
        self._entries[origin] = held
        self._entries.move_to_end(origin)
        while len(self._entries) > self._config.cache_size:
            evicted, _ = self._entries.popitem(last=False)
            self._evictions += 1
            _logger.debug(
                "robots rules evicted to stay within the cache bound",
                extra={"origin": evicted, "cache_size": self._config.cache_size},
            )

    def _decide(self, url: URL, held: _Held, *, from_cache: bool) -> RobotsVerdict:
        """Apply ``held`` to ``url``."""
        rules = held.rules
        delay = _capped_delay(rules.crawl_delay_seconds)
        if rules.status is RobotsStatus.UNREACHABLE and self._config.denies_when_unreachable:
            return RobotsVerdict.deny(
                url,
                reason=REASON_UNREACHABLE,
                status=rules.status,
                crawl_delay_seconds=delay,
                from_cache=from_cache,
            )
        governing = held.matcher.governing(path_of(url))
        if governing is not None and not governing.allow:
            return RobotsVerdict.deny(
                url,
                reason=REASON_DISALLOWED,
                status=rules.status,
                crawl_delay_seconds=delay,
                matched_rule=str(governing),
                from_cache=from_cache,
            )
        return RobotsVerdict.allow(
            url,
            status=rules.status,
            crawl_delay_seconds=delay,
            matched_rule=None if governing is None else str(governing),
            from_cache=from_cache,
        )

    def _record(self, verdict: RobotsVerdict) -> RobotsVerdict:
        """Count ``verdict`` and return it unchanged.

        Counts, and does **not** construct a ``RobotsDenied``. The denial is
        announced by :class:`~crawler.application.services.CrawlerService`,
        which publishes the event and logs it under the same ``event_id``.
        Constructing one here as well produced two events per denial with two
        different ids — a published one and a logged one that could never be
        matched to it — which is precisely the correlation the shared id
        exists to provide.

        The division is the same one the whole design rests on: the policy
        answers whether a URL may be fetched, and the fact worth announcing is
        that this crawler *therefore did not fetch it*, which is the
        application layer's act rather than the policy's.
        """
        if verdict.allowed:
            self._allowed += 1
        else:
            self._denied += 1
        return verdict

    def __repr__(self) -> str:
        return (
            f"CachingRobotsPolicy(agent={self._parser.token!r}, "
            f"origins={len(self._entries)}, ttl={self._config.ttl_seconds}s, "
            f"on_unreachable={self._config.on_unreachable!r})"
        )


def _split(line: str) -> tuple[str | None, str]:
    """Return the lower-cased field and value in ``line``, or ``(None, "")``.

    Comments run to the end of the line and may follow a value, which is how
    ``Disallow: /tmp  # legacy`` is meant to read. A line without a colon
    carries no directive and is skipped.
    """
    text = line.split("#", 1)[0].strip()
    if not text:
        return None, ""
    field_name, separator, value = text.partition(":")
    if not separator:
        return None, ""
    return field_name.strip().lower(), value.strip()


def _normalise_pattern(value: str) -> str:
    """Return ``value`` as a path pattern rooted at the origin.

    Rules are matched against a path, which always begins with ``/``, so a
    pattern that does not would match nothing at all. Sites write them anyway;
    rooting one is the reading that gives the line the meaning it plainly
    intends, and dropping it would silently obey less than the site asked.
    """
    if value.startswith(("/", "*")):
        return value
    return f"/{value}"


def _parse_delay(value: str) -> float | None:
    """Return the ``Crawl-delay`` in ``value``, or ``None`` if it is not one.

    A negative or unreadable delay is discarded rather than clamped to zero:
    zero is a real instruction meaning "no delay", and silently turning a
    malformed line into it would report a host as having asked for something
    it never wrote.
    """
    try:
        delay = float(value)
    except ValueError:
        return None
    return delay if delay >= 0 else None


def _capped_delay(delay: float | None) -> float | None:
    """Return ``delay`` bounded by :data:`MAX_CRAWL_DELAY_SECONDS`."""
    if delay is None:
        return None
    return min(delay, MAX_CRAWL_DELAY_SECONDS)


def _decode(body: bytes, max_bytes: int) -> str:
    """Return the readable text of a ``robots.txt`` body.

    Truncated to ``max_bytes`` before decoding, per RFC 9309 §2.5, which
    requires at least 500 KiB to be parsed and permits ignoring the rest. The
    cap is applied here rather than at the fetcher because it is a property of
    this file format, not of HTTP — the ``Fetcher`` port has one body limit for
    the whole crawler, and a robots-specific one does not belong in it.

    Undecodable bytes are replaced rather than raising. The protocol specifies
    UTF-8, a file that is not is still mostly readable ASCII, and refusing to
    read it would obey nothing.
    """
    return body[:max_bytes].decode("utf-8", errors="replace").lstrip("﻿")
