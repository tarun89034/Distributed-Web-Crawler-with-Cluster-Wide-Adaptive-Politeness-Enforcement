"""The :class:`Ownership` model."""

from dataclasses import dataclass
from datetime import datetime

from crawler.core.value_objects import DomainName, NodeID


@dataclass(frozen=True, slots=True, kw_only=True)
class Ownership:
    """Assignment of a domain to the single node responsible for crawling it.

    Attributes:
        domain: The owned domain.
        owner: The node currently responsible for the domain.
        acquired_at: UTC time at which the owner claimed the domain.
    """

    domain: DomainName
    owner: NodeID
    acquired_at: datetime
