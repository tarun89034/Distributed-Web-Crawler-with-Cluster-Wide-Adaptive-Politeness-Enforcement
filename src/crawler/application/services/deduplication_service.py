"""The :class:`DeduplicationService`."""

from collections.abc import Iterable, Sequence

from crawler.core.clock import Clock, system_clock
from crawler.core.events import DomainEvent, URLAccepted, URLSeen
from crawler.core.interfaces import BloomRepository, EventPublisher, URLFingerprinter
from crawler.core.logging import get_logger
from crawler.core.models import BloomSnapshot, DeduplicationResult
from crawler.core.normalization import normalize_url
from crawler.core.value_objects import URL

_logger = get_logger(__name__)

#: A negative verdict cannot be wrong: at least one bit was newly set, which
#: proves the URL had never been recorded. Bits are never cleared, so the
#: filter has no false negatives.
_CERTAIN: float = 0.0


class DeduplicationService:
    """Answers one question: has this URL already been discovered?

    That is the whole responsibility. The service does not decide whether a
    URL is worth crawling, when it should be crawled, who owns it, or whether
    it is within depth — those are the router's, the scheduler's, the ring's,
    and the crawl policy's business respectively. It reports a verdict, and
    the caller decides what that is worth.

    Keeping it that narrow is what makes the crawl loop terminate. Every
    discovered link passes through here before it can be routed, so a cycle
    of pages linking to each other is broken at the first repeat rather than
    followed forever.

    The verdict is a :class:`DeduplicationResult` rather than a ``bool``,
    because a probabilistic answer that arrives without the probability
    invites callers to treat a maybe as a certainty.

    The service knows nothing of Redis, of bit arrays, or of how a filter is
    sized, and it cannot reach a non-atomic membership test even if a caller
    wanted one — the port does not offer one.
    """

    def __init__(
        self,
        repository: BloomRepository,
        fingerprinter: URLFingerprinter,
        *,
        clock: Clock | None = None,
        events: EventPublisher | None = None,
    ) -> None:
        """Initialise the service.

        Args:
            repository: The shared seen-URL filter. Shared is the operative
                word: every node writes into and reads from the same one, so
                a URL recorded anywhere in the cluster is known everywhere.
            fingerprinter: Derives the identity a verdict is reported under.
                **Must be the same instance the repository was given.** The
                repository fingerprints to place bits and this fingerprints
                to report; two implementations would be two answers, and the
                reported identity would not be the one the bits were written
                at. The composition root passes one object to both.
            clock: Source of decision timestamps; injectable so tests assert
                exact values rather than a range.
            events: Where this service's events are published, or ``None``
                to leave them as log records only.
        """
        self._repository = repository
        self._fingerprinter = fingerprinter
        self._clock = clock if clock is not None else system_clock
        self._events = events
        # The most recently observed fill, used to qualify a positive
        # verdict. Populated only by `snapshot()`: reading the fill scans the
        # whole bit array, and doing that per URL would put an O(m) operation
        # on the hot path to decorate an answer that is already correct.
        self._last_snapshot: BloomSnapshot | None = None

    async def check_and_add(self, url: URL) -> DeduplicationResult:
        """Record ``url`` as discovered and report the verdict.

        Args:
            url: The discovered URL. Normalised here before anything else,
                so that deduplication is decided on the same canonical form
                ownership is. Skipping this would let ``example.com/a`` and
                ``example.com/a/`` occupy two entries and be crawled twice —
                the same class of bug a second normaliser would cause, and
                just as invisible. Normalisation is idempotent, so a caller
                that already normalised pays only for the parse.

        Returns:
            The verdict, carrying the identity it was decided under and how
            far it can be trusted.

        Raises:
            ValidationError: If ``url`` cannot be normalised.
            BloomFilterError: If the filter cannot be queried or updated.
        """
        return await self._decide(normalize_url(url))

    async def filter_new(self, urls: Iterable[URL]) -> Sequence[URL]:
        """Return only those ``urls`` not already discovered, in order.

        The shape a parser's output actually arrives in. Each URL still goes
        through its own atomic check, so a page linking to the same address
        twice yields it once — the duplicate is caught by the filter it just
        wrote to, not by a set built here.

        Returns canonical URLs, since that is the form the verdict was
        reached on and the form the rest of the pipeline must use. Callers
        needing the fingerprint or the confidence of each verdict should use
        :meth:`decide_all` instead.

        Raises:
            ValidationError: If a URL cannot be normalised.
            BloomFilterError: If the filter cannot be queried or updated.
        """
        return [url for url, result in await self.decide_all(urls) if result.is_new]

    async def decide_all(self, urls: Iterable[URL]) -> Sequence[tuple[URL, DeduplicationResult]]:
        """Return a verdict for every URL, paired with its canonical form.

        The same work :meth:`filter_new` does, without discarding the
        verdicts on the way out — for a caller that wants to record why a URL
        was dropped, not merely that it was.

        Raises:
            ValidationError: If a URL cannot be normalised.
            BloomFilterError: If the filter cannot be queried or updated.
        """
        decided: list[tuple[URL, DeduplicationResult]] = []
        for url in urls:
            canonical = normalize_url(url)
            decided.append((canonical, await self._decide(canonical)))
        return decided

    async def snapshot(self) -> BloomSnapshot:
        """Return an estimated view of the filter's state.

        Also refreshes the fill this service reports in later verdicts. That
        makes the confidence figure a function of how often a caller asks for
        statistics, which is the honest arrangement: the alternative is
        either a scan of the whole bit array per URL, or a cached number
        going stale with nothing to say so.

        Raises:
            BloomFilterError: If the filter cannot be read.
        """
        snapshot = await self._repository.snapshot()
        self._last_snapshot = snapshot
        return snapshot

    async def _decide(self, canonical: URL) -> DeduplicationResult:
        """Decide ``canonical``, which has already been normalised.

        One decision path, so the verdict, the log record, and the event can
        never be assembled differently by two callers.
        """
        already_seen = await self._repository.check_and_add(canonical)
        result = DeduplicationResult(
            already_seen=already_seen,
            fingerprint=self._fingerprinter.fingerprint(canonical),
            decision_timestamp=self._clock(),
            estimated_false_positive_rate=self._confidence_in(already_seen),
        )
        if already_seen:
            self._log_seen(canonical, result)
        else:
            self._log_accepted(canonical, result)
        return result

    def _confidence_in(self, already_seen: bool) -> float | None:
        """Return the chance that ``already_seen`` is wrong, if it is known."""
        if not already_seen:
            return _CERTAIN
        if self._last_snapshot is None:
            return None
        return self._last_snapshot.estimated_false_positive_rate

    def _publish(self, event: DomainEvent) -> None:
        """Publish ``event``, if anything is listening."""
        if self._events is not None:
            self._events.publish(event)

    def _log_accepted(self, url: URL, result: DeduplicationResult) -> None:
        """Record that a URL entered the crawl for the first time."""
        event = URLAccepted(url=url, fingerprint=result.fingerprint)
        self._publish(event)
        _logger.info(
            "url accepted",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "url": url.value,
                "domain": url.domain.value,
                "fingerprint": str(result.fingerprint),
            },
        )

    def _log_seen(self, url: URL, result: DeduplicationResult) -> None:
        """Record that a URL was suppressed as already known.

        At DEBUG rather than INFO. Most links on most pages point somewhere
        already crawled, so this is the high-volume case by a wide margin;
        the URLs that get *through* are the INFO-level signal. The same
        reasoning the scheduler applies to blocked dispatches.
        """
        event = URLSeen(url=url, fingerprint=result.fingerprint)
        self._publish(event)
        _logger.debug(
            "url already seen",
            extra={
                "event": type(event).__name__,
                "event_id": str(event.event_id),
                "url": url.value,
                "domain": url.domain.value,
                "fingerprint": str(result.fingerprint),
                "estimated_false_positive_rate": result.estimated_false_positive_rate,
            },
        )
