"""The :class:`URLFingerprint` value object."""

from dataclasses import dataclass

from crawler.core.exceptions import ValidationError

#: Width of a fingerprint. SHA-256 emits 32 bytes; the value object fixes the
#: width so a shorter digest cannot be substituted without the change being
#: visible here rather than showing up as a skewed Bloom filter.
FINGERPRINT_BYTES = 32

#: Bytes in each independent half, for algorithms needing two hash values.
_HALF_BYTES = FINGERPRINT_BYTES // 2


@dataclass(frozen=True, slots=True)
class URLFingerprint:
    """The identity a URL is deduplicated under.

    One concept, one value object — the same treatment
    :class:`~crawler.core.value_objects.NodeID`,
    :class:`~crawler.core.value_objects.EnvelopeID`, and
    :class:`~crawler.core.value_objects.DomainName` get. A fingerprint is
    what the Bloom filter actually stores: not a URL, and not a ring
    position, but a fixed-width digest standing in for an address.

    Naming it buys one thing in particular. The digest algorithm is a *wire
    format* — every node must derive the same bits for the same URL, and
    changing it invalidates every bit already recorded cluster-wide. Routing
    the whole crawler through one type means switching to MurmurHash3,
    xxHash, or a wider digest is a change in one place with one set of tests,
    rather than an edit to every component that happened to call
    ``hashlib`` on a URL.

    Fingerprints are produced by a
    :class:`~crawler.infrastructure.hashing.URLFingerprinter`; this type only
    holds and validates one. Deriving it is an infrastructure decision about
    which digest to use, and core has no business having an opinion.

    Attributes:
        value: The raw digest, exactly :data:`FINGERPRINT_BYTES` long.

    Raises:
        ValidationError: If the digest is not bytes of the expected width.
    """

    value: bytes

    def __post_init__(self) -> None:
        if not isinstance(self.value, bytes):
            raise ValidationError(f"url fingerprint must be bytes, got {type(self.value).__name__}")
        if len(self.value) != FINGERPRINT_BYTES:
            raise ValidationError(
                f"url fingerprint must be {FINGERPRINT_BYTES} bytes, got {len(self.value)}"
            )

    def halves(self) -> tuple[int, int]:
        """Return the digest as two independent unsigned integers.

        Double hashing needs two hash values, and drawing both from one
        digest is what makes a single pass over the URL enough for *k* bit
        positions. Splitting a uniformly distributed digest yields halves
        that are themselves uniform and independent, so this is a free second
        hash rather than an approximation of one.

        The slicing lives here rather than in the Bloom filter so exactly one
        component knows the digest's internal layout.
        """
        return (
            int.from_bytes(self.value[:_HALF_BYTES], byteorder="big", signed=False),
            int.from_bytes(self.value[_HALF_BYTES:], byteorder="big", signed=False),
        )

    def hex(self) -> str:
        """Return the digest as a lower-case hexadecimal string, for logs."""
        return self.value.hex()

    def __str__(self) -> str:
        # Truncated: a log line wants enough to correlate two records, not 64
        # characters of digest on every discovered URL.
        return self.value.hex()[:16]
