"""The :class:`DeduplicationService`."""

from collections.abc import Iterable, Sequence

from crawler.core.events import URLAccepted, URLSeen
from crawler.core.interfaces import BloomRepository
from crawler.core.logging import get_logger
from crawler.core.models import BloomSnapshot
from crawler.core.normalization import normalize_url
from crawler.core.value_objects import URL

_logger = get_logger(__name__)


class DeduplicationService:
    """Answers one question: has this URL already been discovered?

    That is the whole responsibility. The service does not decide whether a
    URL is worth crawling, when it should be crawled, who owns it, or whether
    it is within depth — those are the router's, the scheduler's, the ring's,
    and the crawl policy's business respectively. It reports *new* or *not
    new*, and the caller decides what that is worth.

    Keeping it that narrow is what makes the crawl loop terminate. Every
    discovered link passes through here before it can be routed, so a cycle
    of pages linking to each other is broken at the first repeat rather than
    followed forever.

    The service depends on the :class:`BloomRepository` port and nothing
    else. It has never heard of Redis, of bit arrays, or of the digest used
    to fingerprint a URL, and it cannot reach a non-atomic membership test
    even if a future caller wanted one — the port does not offer one.
    """

    def __init__(self, repository: BloomRepository) -> None:
        """Initialise the service.

        Args:
            repository: The shared seen-URL filter. Shared is the operative
                word: every node writes into and reads from the same one, so
                a URL recorded anywhere in the cluster is known everywhere.
        """
        self._repository = repository

    async def check_and_add(self, url: URL) -> bool:
        """Record ``url`` as discovered and report whether it already was.

        Args:
            url: The discovered URL. Normalised here before anything else,
                so that deduplication is decided on the same canonical form
                ownership is. Skipping this would let ``example.com/a`` and
                ``example.com/a/`` occupy two entries and be crawled twice —
                the same class of bug a second normaliser would cause, and
                just as invisible. Normalisation is idempotent, so a caller
                that already normalised pays only for the parse.

        Returns:
            ``True`` if the URL was already known and should not be crawled
            again, ``False`` if this call is what recorded it.

        Raises:
            ValidationError: If ``url`` cannot be normalised.
            BloomFilterError: If the filter cannot be queried or updated.
        """
        canonical = normalize_url(url)
        already_seen = await self._repository.check_and_add(canonical)
        if already_seen:
            self._log_seen(canonical)
        else:
            self._log_accepted(canonical)
        return already_seen

    async def filter_new(self, urls: Iterable[URL]) -> Sequence[URL]:
        """Return only those ``urls`` not already discovered, in order.

        The shape a parser's output actually arrives in. Each URL still goes
        through its own atomic check, so a page linking to the same address
        twice yields it once — the duplicate is caught by the filter it just
        wrote to, not by a set built here.

        Raises:
            ValidationError: If a URL cannot be normalised.
            BloomFilterError: If the filter cannot be queried or updated.
        """
        accepted: list[URL] = []
        for url in urls:
            canonical = normalize_url(url)
            if not await self._repository.check_and_add(canonical):
                self._log_accepted(canonical)
                accepted.append(canonical)
            else:
                self._log_seen(canonical)
        return accepted

    async def snapshot(self) -> BloomSnapshot:
        """Return an estimated view of the filter's state.

        Raises:
            BloomFilterError: If the filter cannot be read.
        """
        return await self._repository.snapshot()

    @staticmethod
    def _log_accepted(url: URL) -> None:
        """Record that a URL entered the crawl for the first time."""
        event = URLAccepted(url=url)
        _logger.info(
            "url accepted",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "url": url.value,
                "domain": url.domain.value,
            },
        )

    @staticmethod
    def _log_seen(url: URL) -> None:
        """Record that a URL was suppressed as already known.

        At DEBUG rather than INFO. Most links on most pages point somewhere
        already crawled, so this is the high-volume case by a wide margin;
        the URLs that get *through* are the INFO-level signal. The same
        reasoning the scheduler applies to blocked dispatches.
        """
        event = URLSeen(url=url)
        _logger.debug(
            "url already seen",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "url": url.value,
                "domain": url.domain.value,
            },
        )
