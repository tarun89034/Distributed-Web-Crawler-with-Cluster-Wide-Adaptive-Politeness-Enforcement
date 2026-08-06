"""The operational endpoint — ``/health``, ``/ready``, and ``/metrics``.

A second HTTP server, deliberately separate from the forwarding endpoint.
They serve different audiences over different trust boundaries: the enqueue
endpoint takes work from peer nodes and belongs on a network peers can reach,
while this one takes polls from an orchestrator and a scraper and belongs
wherever those live. Sharing one port would mean one exposure decision for
two very different things, and would put a scraper's traffic through the same
server that admits crawl work.

Every endpoint is read-only. Nothing here enqueues, dispatches, adjusts a
rate, or changes membership — a monitoring surface that could change the
system it monitors is one nobody can safely poll.
"""

import json
from typing import Any, Final, final

from aiohttp import web

from crawler.core.domain import HealthStatus
from crawler.core.logging import get_logger
from crawler.core.models import CheckReport, OperationalCheck, ReadinessReport
from crawler.infrastructure.observability.health import HealthMonitor
from crawler.infrastructure.observability.metrics import (
    MetricsCollector,
    MetricsSnapshot,
    render_prometheus,
)

_logger = get_logger(__name__)

HEALTH_PATH: Final = "/health"
READY_PATH: Final = "/ready"
METRICS_PATH: Final = "/metrics"

#: Health maps onto a status an orchestrator reads without parsing a body.
#: ``DEGRADED`` answers 200: the node is working, and a probe that failed it
#: would restart a node whose only problem is somewhere else.
_HEALTH_STATUS_CODES: Final[dict[HealthStatus, int]] = {
    HealthStatus.HEALTHY: 200,
    HealthStatus.DEGRADED: 200,
    HealthStatus.UNHEALTHY: 503,
}

#: Not ready is 503, which is what every orchestrator and load balancer reads
#: as "do not send this one work yet".
_NOT_READY_STATUS: Final = 503

_PROMETHEUS_CONTENT_TYPE: Final = "text/plain; version=0.0.4; charset=utf-8"

#: How long ``aclose`` waits for in-flight polls before dropping them. Short:
#: a scrape is cheap to retry and nothing depends on one completing.
_SHUTDOWN_TIMEOUT_SECONDS: Final = 1.0


@final
class OperationalServer:
    """Serves health, readiness, and metrics over HTTP.

    Owns its own runner, created on :meth:`start` and released on
    :meth:`aclose`, so two can run in one process — which is what the tests
    do. There is no module-level application and no global state.

    **It is closed last, on purpose.** During an orderly stop every other
    subsystem is going away, and the endpoint that reports what is happening
    should outlive the things it reports on. A monitoring surface that
    disappeared first would make every shutdown look, from outside, like a
    crash.
    """

    __slots__ = ("_collector", "_host", "_monitor", "_node_id", "_port", "_runner", "_site")

    def __init__(
        self,
        monitor: HealthMonitor,
        collector: MetricsCollector,
        *,
        node_id: str,
        host: str = "127.0.0.1",
        port: int = 9100,
    ) -> None:
        """Initialise the server.

        Args:
            monitor: Answers health and readiness.
            collector: Gathers metrics.
            node_id: Labels every metric series, so a cluster scraped into
                one place stays attributable.
            host: Interface to bind. Loopback by default, matching the
                forwarding endpoint: a surface that reports internal state
                should be exposed deliberately rather than by leaving a
                default in place.
            port: Port to bind. ``0`` asks for a free one.
        """
        self._monitor = monitor
        self._collector = collector
        self._node_id = node_id
        self._host = host
        self._port = port
        self._runner: web.AppRunner | None = None
        self._site: web.TCPSite | None = None

    def build_application(self) -> web.Application:
        """Return the application serving the operational endpoints.

        Exposed separately from :meth:`start` so the routes can be exercised
        without binding a socket, which is how most of the tests read them.
        """
        app = web.Application()
        app.router.add_get(HEALTH_PATH, self._handle_health)
        app.router.add_get(READY_PATH, self._handle_ready)
        app.router.add_get(METRICS_PATH, self._handle_metrics)
        return app

    @property
    def running(self) -> bool:
        """Whether the endpoint is listening."""
        return self._site is not None

    @property
    def port(self) -> int:
        """Return the port actually bound.

        Differs from the configured one whenever ``0`` was asked for.

        Raises:
            RuntimeError: If the server is not running, since there is no
                port to report and returning the configured ``0`` would be a
                lie a caller could connect to.
        """
        if self._runner is None or not self._runner.addresses:
            raise RuntimeError("operational server is not running")
        address: Any = self._runner.addresses[0]
        return int(address[1])

    async def start(self) -> None:
        """Bind the endpoint and begin answering polls.

        Raises:
            RuntimeError: If already running. Binding twice is a wiring bug,
                and the second attempt would fail less legibly.
        """
        if self._runner is not None:
            raise RuntimeError("operational server is already running")
        runner = web.AppRunner(self.build_application(), shutdown_timeout=_SHUTDOWN_TIMEOUT_SECONDS)
        await runner.setup()
        site = web.TCPSite(runner, self._host, self._port)
        await site.start()
        self._runner, self._site = runner, site
        _logger.info(
            "operational endpoint listening",
            extra={
                "host": self._host,
                "port": self.port,
                "paths": [HEALTH_PATH, READY_PATH, METRICS_PATH],
            },
        )

    async def aclose(self) -> None:
        """Stop serving and release the socket. Idempotent."""
        if self._runner is None:
            return
        runner, self._runner, self._site = self._runner, None, None
        await runner.cleanup()
        _logger.info("operational endpoint stopped")

    async def _handle_health(self, _: web.Request) -> web.StreamResponse:
        """Answer ``GET /health``."""
        report = await self._monitor.health()
        return web.json_response(
            _health_body(report),
            status=_HEALTH_STATUS_CODES[report.status],
            dumps=_dumps,
        )

    async def _handle_ready(self, _: web.Request) -> web.StreamResponse:
        """Answer ``GET /ready``."""
        report = await self._monitor.readiness()
        return web.json_response(
            _readiness_body(report),
            status=200 if report.ready else _NOT_READY_STATUS,
            dumps=_dumps,
        )

    async def _handle_metrics(self, request: web.Request) -> web.StreamResponse:
        """Answer ``GET /metrics``, in Prometheus text or JSON.

        Prometheus by default because that is what a scraper will ask for.
        ``?format=json`` exists for a human with ``curl`` and for the CLI,
        which would otherwise have to parse the exposition format to display
        numbers it already had.
        """
        snapshot = await self._collector.collect()
        if request.query.get("format") == "json":
            return web.json_response(_metrics_body(snapshot), dumps=_dumps)
        # The version parameter is part of what identifies the exposition
        # format, so it is set through the header rather than left to
        # aiohttp's default charset handling. Passing both a Content-Type
        # header and content_type is rejected, which is why only one is given.
        return web.Response(
            text=render_prometheus(snapshot, node_id=self._node_id),
            headers={"Content-Type": _PROMETHEUS_CONTENT_TYPE},
        )

    def __repr__(self) -> str:
        return f"OperationalServer(host={self._host!r}, port={self._port}, running={self.running})"


def _health_body(report: CheckReport) -> dict[str, Any]:
    """Return the JSON body for a health response."""
    return {
        "status": report.status.value,
        "checked_at": report.checked_at.isoformat(),
        "duration_ms": round(report.duration_seconds * 1000, 3),
        "checks": [_check_body(check) for check in report.checks],
    }


def _readiness_body(report: ReadinessReport) -> dict[str, Any]:
    """Return the JSON body for a readiness response."""
    return {
        "ready": report.ready,
        "checked_at": report.checked_at.isoformat(),
        "pending": list(report.pending),
        "checks": [_check_body(check) for check in report.checks],
    }


def _check_body(check: OperationalCheck) -> dict[str, Any]:
    """Return one check, rendered.

    The remedy is included only when there is one and the check did not pass.
    A body that repeated "nothing to do" for every healthy check would bury
    the one line somebody needs to read.
    """
    body: dict[str, Any] = {
        "name": check.name,
        "status": check.status.value,
        "detail": check.detail,
        "critical": check.critical,
    }
    if check.remedy is not None and not check.passed:
        body["remedy"] = check.remedy
    return body


def _metrics_body(snapshot: MetricsSnapshot) -> dict[str, Any]:
    """Return every metric as JSON, for a human or the CLI."""
    return {
        "collected_at": snapshot.collected_at.isoformat(),
        "duration_ms": round(snapshot.duration_seconds * 1000, 3),
        "complete": snapshot.complete,
        "errors": list(snapshot.errors),
        "metrics": [
            {
                "name": metric.qualified_name,
                "value": metric.value,
                "kind": metric.kind,
                "help": metric.help_text,
                **({"labels": dict(metric.labels)} if metric.labels else {}),
            }
            for metric in snapshot.metrics
        ],
    }


def _dumps(payload: Any) -> str:
    """Serialise a response body.

    Compact and key-sorted, matching the coordination store's codec: a body
    that is diffable between two polls is worth more than one that is pretty.
    """
    return json.dumps(payload, separators=(",", ":"), sort_keys=True, default=str)
