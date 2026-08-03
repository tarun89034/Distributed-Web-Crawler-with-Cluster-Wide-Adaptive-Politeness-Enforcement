"""Use cases: single-purpose entry points into the application layer.

Future milestones add one class per user-visible operation (seed a crawl,
drain a node, rebalance ownership, …), each composing the services in
``crawler.application.services``. Kept as a package now so the layer's shape
is fixed before behaviour exists.
"""
