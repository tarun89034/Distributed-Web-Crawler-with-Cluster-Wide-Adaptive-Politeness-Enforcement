"""The :class:`MonitoringService` skeleton."""

from crawler.core.interfaces import HeartbeatRepository, StatusReporter


class MonitoringService:
    """Aggregates cluster health and publishes it to status surfaces.

    Behaviour arrives with the monitoring milestone; this class currently
    only declares its collaborators.
    """

    def __init__(
        self,
        heartbeat_repository: HeartbeatRepository,
        status_reporter: StatusReporter,
    ) -> None:
        self._heartbeat_repository = heartbeat_repository
        self._status_reporter = status_reporter
