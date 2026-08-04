"""Self-validating value objects shared across the domain.

Value objects are immutable, compare by value, and refuse to exist in an
invalid state — constructing one either succeeds with a valid value or raises
:class:`crawler.core.exceptions.ValidationError`.
"""

from crawler.core.value_objects.domain_name import DomainName
from crawler.core.value_objects.envelope_id import EnvelopeID
from crawler.core.value_objects.node_id import NodeID
from crawler.core.value_objects.url import URL
from crawler.core.value_objects.url_fingerprint import (
    FINGERPRINT_BYTES,
    URLFingerprint,
)

__all__ = [
    "FINGERPRINT_BYTES",
    "URL",
    "DomainName",
    "EnvelopeID",
    "NodeID",
    "URLFingerprint",
]
