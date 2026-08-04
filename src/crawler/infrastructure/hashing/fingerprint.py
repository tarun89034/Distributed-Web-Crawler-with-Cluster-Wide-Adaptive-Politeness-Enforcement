"""Turning a URL into the identity it is deduplicated under.

This mirrors :mod:`crawler.infrastructure.hashing.hash_function` one level up:
a protocol plus a SHA-256 default, so the digest can be swapped without
touching anything that consumes fingerprints.

**Why this is separate from ``HashFunction``.** Both compute SHA-256, and it
would be tempting to have one call the other. They answer different questions
and must be free to diverge:

- ``HashFunction`` places a key on the ring. Its output is a *position* in
  ``[0, 2**256)``, and its only requirement is a uniform spread.
- ``URLFingerprinter`` establishes a URL's *identity*. Its output is the
  input to bit positions in a Bloom filter that may already hold billions of
  URLs.

Both are effectively wire formats — changing either reshuffles state
cluster-wide — but they invalidate *different* state. Swapping the ring's
digest for a faster non-cryptographic one is a reasonable thing to want, and
it must not silently reset every bit in the seen-URL filter as a side effect.
Wiring them together would make that one edit away. The composition root can
still hand both the same :class:`HashFunction` if a deployment wants that;
what it cannot do is make the coupling implicit.
"""

from typing import Protocol, final

from crawler.core.value_objects import FINGERPRINT_BYTES, URL, URLFingerprint
from crawler.infrastructure.hashing.hash_function import HashFunction, Sha256HashFunction


class URLFingerprinter(Protocol):
    """Derives the deduplication identity of a URL.

    Implementations must be deterministic and free of process-level state.
    Every node in the cluster derives fingerprints independently and writes
    the resulting bits into one shared filter, so two nodes disagreeing about
    a URL's fingerprint would silently split it into two entries and crawl it
    twice.
    """

    def fingerprint(self, url: URL) -> URLFingerprint:
        """Return the fingerprint of ``url``."""
        ...


@final
class Sha256UrlFingerprinter:
    """Default :class:`URLFingerprinter`: the full SHA-256 digest of the URL.

    SHA-256 is chosen for its uniform output distribution, not its
    cryptographic strength. Uniformity is the property the Bloom filter
    depends on: bit positions derived from a skewed digest would collide far
    more than the sizing equations predict, and the filter would exceed its
    designed false-positive rate long before it was full.

    The digest is produced by a :class:`HashFunction`, so the one place the
    project computes SHA-256 over a string serves both purposes without the
    two being locked together.
    """

    __slots__ = ("_hash_function",)

    def __init__(self, hash_function: HashFunction | None = None) -> None:
        """Initialise the fingerprinter.

        Args:
            hash_function: Digest used to derive fingerprints. Defaults to
                :class:`Sha256HashFunction`. Injectable so a test can pin
                engineered collisions, and so a deployment can move to a
                faster digest deliberately rather than by accident.
        """
        self._hash_function = hash_function if hash_function is not None else Sha256HashFunction()

    def fingerprint(self, url: URL) -> URLFingerprint:
        """Return the fingerprint of ``url``.

        The URL is fingerprinted as given. Reducing two spellings of one
        address to one identity is normalisation's job, and it has already
        happened by the time a URL reaches here — see
        :class:`~crawler.application.services.DeduplicationService`, which
        canonicalises before asking.
        """
        position = self._hash_function.hash(url.value)
        # Big-endian and fixed-width, matching how the ring consumes the same
        # digest, so a fingerprint is reproducible from the hash function
        # alone. A hash function narrower than the digest width is padded
        # rather than rejected: the value object owns the width contract.
        return URLFingerprint(position.to_bytes(FINGERPRINT_BYTES, byteorder="big", signed=False))

    def __repr__(self) -> str:
        return f"Sha256UrlFingerprinter({type(self._hash_function).__name__})"
