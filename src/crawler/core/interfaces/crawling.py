"""Crawling ports: fetching pages and extracting links."""

from collections.abc import Sequence
from typing import Protocol

from crawler.core.models import FetchResult
from crawler.core.value_objects import URL


class Fetcher(Protocol):
    """Retrieves a URL over HTTP."""

    async def fetch(self, url: URL) -> FetchResult:
        """Fetch ``url`` and return the response.

        Raises:
            NetworkError: If the request fails or times out.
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
