"""Robots policy port.

Answers one question — *may this URL be fetched?* — and hides everything
behind it: which host publishes the rules, how they are retrieved, how long
they are held, and how a path is matched against a pattern. A caller sees a
:class:`~crawler.core.models.RobotsVerdict` and never a ``robots.txt``.

The split this draws is the one the whole architecture rests on. The parser
extracts; the policy decides; the politeness controller times; the orchestrator
does as it is told. ``RobotsPolicy`` is the *decides* half, expressed as a port
so the decision can be replaced, disabled, or driven by a stub in a test
without any of the other three noticing.

Deliberately **not** a method on :class:`~crawler.core.interfaces.Fetcher`. A
fetcher that consulted robots before every request would be a fetcher that
sometimes refuses to fetch, which is policy hidden inside transport — and it
would make the decision invisible at the point in the crawl where it is taken.
"""

from typing import Protocol

from crawler.core.models import RobotsVerdict
from crawler.core.value_objects import URL


class RobotsPolicy(Protocol):
    """Decides whether the Robots Exclusion Protocol permits fetching a URL."""

    async def evaluate(self, url: URL) -> RobotsVerdict:
        """Return whether ``url`` may be fetched, and why.

        Asynchronous because answering may require retrieving the host's
        ``robots.txt``. Implementations are expected to hold what they
        retrieve, so the overwhelming majority of calls complete without any
        I/O at all — but the signature must admit the call that does, and a
        synchronous port would force the retrieval somewhere it does not
        belong.

        **Never raises for an unreachable host.** A ``robots.txt`` that cannot
        be retrieved is an ordinary condition of the web, and what it implies —
        crawl anyway, or hold off — is a configured decision that belongs to
        the implementation. Returning a verdict rather than raising keeps that
        decision in one place instead of duplicating it in every caller's
        exception handler.
        """
        ...
