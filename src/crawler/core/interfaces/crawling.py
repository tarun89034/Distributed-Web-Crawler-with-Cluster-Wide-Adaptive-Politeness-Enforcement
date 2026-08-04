"""Crawling ports: fetching pages and extracting links."""

from collections.abc import Sequence
from typing import Protocol

from crawler.core.models import FetchResult, QueueEntry
from crawler.core.value_objects import URL


class Fetcher(Protocol):
    """Retrieves a dispatched URL over HTTP.

    Takes the :class:`QueueEntry` the scheduler hands out, so the fetcher
    slots directly onto the end of the dispatch pipeline.
    """

    async def fetch(self, entry: QueueEntry) -> FetchResult:
        """Fetch ``entry``'s URL and return the response.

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
