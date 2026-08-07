"""Same-host canonical policy.

The implementation of :class:`~crawler.core.interfaces.CanonicalPolicy`, and
the whole of the rule it enforces. Placed beside ``CachingRobotsPolicy``
because both interpret something a *page* published: robots rules and
canonical claims are the two things a site says about how it should be
crawled, and both are read here and obeyed by the orchestrator.

It is deliberately the shortest module in the package. The security property
this crawler depends on should be legible in one screen, and a reader who
wants to know whether the boundary holds should not have to establish
anything about caching, state, or ordering before they can answer.
"""

from crawler.core.interfaces import CanonicalPolicy
from crawler.core.logging import get_logger
from crawler.core.models import CanonicalVerdict
from crawler.core.normalization import normalize_url
from crawler.core.value_objects import URL

_logger = get_logger(__name__)


class SameHostCanonicalPolicy(CanonicalPolicy):
    """Honours a canonical claim only when it names the host that made it.

    Three branches, in the order they are cheapest to decide:

    ==============================  ====================================
    The claim names…                Outcome
    ==============================  ====================================
    the page itself                 ``SELF_REFERENTIAL`` — nothing to do
    another URL on the same host    ``HONOURED``
    a URL on a different host       ``REJECTED``
    ==============================  ====================================

    **Hosts are compared, not origins.** ``http://a.example/x`` may name
    ``https://a.example/y`` and be believed: the scheme is not part of the
    question, because ownership and politeness key on the host and a site
    migrating to TLS is the commonest honest use of the tag there is. It may
    not name ``https://b.example/y``, nor ``https://sub.a.example/y`` — a
    subdomain is a different host, and this policy has no public-suffix list
    with which to decide that two hosts are "really" the same site. Refusing
    to guess is the conservative direction: it costs coverage, not safety.

    **Stateless and pure**, which is the property that makes the rule
    auditable. There is no cache to poison, no ordering to reason about, and
    no input that can make one call answer differently from the next.
    """

    __slots__ = ()

    def evaluate(self, *, source_url: URL, declared_url: URL) -> CanonicalVerdict:
        """Return what ``declared_url`` may do, given that ``source_url`` said it.

        Both URLs are normalised before comparison. The parser normalises what
        it extracts, so in practice this is idempotent — but the port admits
        any caller, and a comparison that depended on the caller having
        normalised first would be a rule with a precondition nobody enforces.
        """
        source = normalize_url(source_url)
        declared = normalize_url(declared_url)

        if source == declared:
            return CanonicalVerdict.self_referential(source_url=source, declared_url=declared)

        if source.host != declared.host:
            verdict = CanonicalVerdict.reject(source_url=source, declared_url=declared)
            _logger.info(
                "canonical claim names a different host; refused",
                extra={
                    "url": source.value,
                    "declared_url": declared.value,
                    "source_host": source.host,
                    "declared_host": declared.host,
                    "reason": verdict.reason,
                },
            )
            return verdict

        return CanonicalVerdict.honour(source_url=source, declared_url=declared)
