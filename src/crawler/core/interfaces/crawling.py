"""Crawling ports: fetching pages and extracting links."""

from typing import Protocol

from crawler.core.models import FetchContext, FetchResult, ParseResult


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
    """Extracts links and metadata from a fetched page.

    Parsing is CPU-bound and needs no I/O, so the port is synchronous —
    unlike :class:`Fetcher`. Callers offload to an executor if a document is
    large enough to matter.
    """

    def parse(self, page: FetchResult) -> ParseResult:
        """Return the links and metadata found in ``page``.

        Reports what the document says and decides nothing: no URL is
        filtered for having been seen, none is scheduled, and canonical and
        robots declarations are recorded rather than obeyed.
        """
        ...
