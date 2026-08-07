"""Canonical policy port: what a page's canonical claim is allowed to mean.

A page may declare ``<link rel="canonical" href="...">`` to say "the real
address of this content is over there". Believing it is useful — it is how a
crawler finds the clean form of a URL wearing tracking parameters, and how it
reaches a canonical page nothing happens to link to.

It is also **attacker-controlled page content**, which is what makes this a
port rather than three lines in the orchestrator.

The threat
----------
The naive implementation — treat the declared URL as the deduplication key
for the page just fetched — hands any page on the internet the ability to
record an arbitrary URL as *seen*. The seen-URL filter is a Bloom filter,
shared across the cluster, and it cannot delete. One page could therefore bar
one URL from the crawl **permanently**, and a page with a rotating canonical
could bar a great many. That is a denial of crawl, achievable by publishing a
single tag, and it is the reason canonical handling was the last capability
built rather than one of the first.

Three smaller threats follow the same shape: a cross-host claim would move
work onto another node's ring position and another domain's politeness bucket;
a claim chased transitively would let two pages point at each other and spin;
and a claim honoured unconditionally would let one page inject one arbitrary
URL per fetch.

The rule
--------
One sentence governs the whole feature:

    **A canonical claim may only affect URLs on the host that made it.**

That is defensible because a site can *already* control which of its own URLs
are crawled — through ``robots.txt``, through ``nofollow``, through
redirects. Honouring a same-host claim grants no authority a site did not
already have. Honouring a cross-host claim grants authority over someone
else's resources to whoever can publish a tag, which is not a trade any
configuration should be able to make.

**This rule is a security boundary and is deliberately not configurable.**
``CRAWLER_CANONICAL_ENABLED=false`` turns the feature off entirely; there is
no setting that turns it on and relaxes the boundary. A dangerous option that
exists is an option that ends up set.

Host, not origin
----------------
Equality is on the **host** alone: scheme and port may differ. Requiring a
full origin match would reject the commonest legitimate claim there is — an
``http`` page naming its ``https`` self during a migration — while adding no
safety, since ownership and politeness both key on the host. No public-suffix
list is used and none is wanted: ``a.example.com`` and ``example.com`` are
different hosts, and a claim across them is refused. Conservative in the
direction that costs coverage rather than the direction that costs safety.

What the caller does with the answer
------------------------------------
An honoured claim enters the crawl as an **ordinary discovery** — normalised,
deduplicated, routed by ownership, and queued — never written into a frontier
directly. That is what makes cycles a non-issue: a claim is never chased, so
``A`` naming ``B`` while ``B`` names ``A`` terminates the first time
deduplication is asked.
"""

from typing import Protocol

from crawler.core.models import CanonicalVerdict
from crawler.core.value_objects import URL


class CanonicalPolicy(Protocol):
    """Decides whether a page's canonical claim may be believed.

    **Synchronous, and pure.** The decision is a computation over the two URLs
    it is handed: no I/O, no clock, no state between calls, nothing held per
    page or per host. That is what lets the rule be exercised exhaustively in
    a unit test with no fixture, and what keeps a canonical decision from
    introducing a suspension point into the crawl path.

    Purity is also what makes the security property checkable by reading one
    function. A policy that cached, or that consulted anything, would need a
    reader to establish that the cache could not be poisoned before they
    could establish that the rule held.
    """

    def evaluate(self, *, source_url: URL, declared_url: URL) -> CanonicalVerdict:
        """Return what ``declared_url`` may do, given that ``source_url`` said it.

        Args:
            source_url: The URL the page was served from. The claim's only
                authority: a page speaks for the host that served it and for
                no other.
            declared_url: The URL the page named, already resolved to absolute
                form and normalised by the parser.

        Returns:
            A verdict. Implementations must answer for every pair, including
            a declared URL identical to the source and one on an unrelated
            host — there is no input for which refusing to answer is
            preferable to a rejection.
        """
        ...
