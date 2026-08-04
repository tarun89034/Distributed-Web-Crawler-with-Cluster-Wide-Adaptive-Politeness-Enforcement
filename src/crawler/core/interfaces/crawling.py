"""Crawling ports: fetching pages and extracting links."""

from collections.abc import Sequence
from typing import Protocol

from crawler.core.models import FetchContext, FetchResult
from crawler.core.value_objects import URL


class Fetcher(Protocol):
    """Retrieves a dispatched URL over HTTP.

    Takes a :class:`FetchContext` rather than a bare
    :class:`~crawler.core.models.QueueEntry`: the work item says *what* to
    fetch, and the context adds the circumstances of this attempt. Passing
    them together means later concerns — retries, deadlines — extend the
    context instead of growing this signature.
    """

    async def fetch(self, context: FetchContext) -> FetchResult:
        """Fetch ``context``'s URL and return the response.

        A response is returned for every status the server produces,
        including ``404`` and ``500``: those are answers, not failures.
        Only the absence of a response raises.

        Raises:
            NetworkError: If no response could be obtained — connection
                failure, timeout, too many redirects, or an oversized body.
        """
        ...


class Parser(Protocol):
    """Extracts crawlable links from a fetched page.

    Parsing is CPU-bound, so the port is synchronous; callers offload to an
    executor if needed.
    """

    def extract_links(self, page: FetchResult) -> Sequence[URL]:
        """Return absolute URLs discovered in ``page``, resolved and filtered."""
        ...
