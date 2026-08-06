"""Observability adapters: health, readiness, and metrics.

Everything here is read-only. It gathers state the crawler already keeps,
answers questions about it, and serves those answers over HTTP — and nothing
in it can change a crawl decision, which is what makes it safe to poll at any
rate from anywhere.
"""

from crawler.infrastructure.observability.health import HealthMonitor
from crawler.infrastructure.observability.metrics import (
    NAMESPACE,
    Metric,
    MetricsCollector,
    MetricsSnapshot,
    render_prometheus,
    render_text,
)
from crawler.infrastructure.observability.server import (
    HEALTH_PATH,
    METRICS_PATH,
    READY_PATH,
    OperationalServer,
)

__all__ = [
    "HEALTH_PATH",
    "METRICS_PATH",
    "NAMESPACE",
    "READY_PATH",
    "HealthMonitor",
    "Metric",
    "MetricsCollector",
    "MetricsSnapshot",
    "OperationalServer",
    "render_prometheus",
    "render_text",
]
