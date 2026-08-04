"""Fingerprinting port: the identity a URL is deduplicated under.

Declared here rather than beside its adapter because two layers now need to
name it. The Bloom repository uses one to address bits; the deduplication
service uses one to report, in its result, the identity a decision was made
under. Application code may not import ``infrastructure``, so the protocol
lives in ``core`` and the SHA-256 implementation stays in
:mod:`crawler.infrastructure.hashing` — the same arrangement ``Fetcher`` and
``AiohttpFetcher`` have.
"""

from typing import Protocol

from crawler.core.value_objects import URL, URLFingerprint


class URLFingerprinter(Protocol):
    """Derives the deduplication identity of a URL.

    Implementations must be deterministic and free of process-level state.
    Every node in the cluster derives fingerprints independently and writes
    the resulting bits into one shared filter, so two nodes disagreeing about
    a URL's fingerprint would silently split it into two entries and crawl it
    twice.

    The same requirement holds *within* a node. The service and the
    repository each fingerprint the URL they are handed — one to report the
    identity, one to place the bits — so the composition root hands both the
    same instance. Two implementations would be two answers.
    """

    def fingerprint(self, url: URL) -> URLFingerprint:
        """Return the fingerprint of ``url``."""
        ...
