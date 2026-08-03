"""The :class:`HeartbeatService` skeleton."""

from crawler.core.config import HeartbeatConfig
from crawler.core.interfaces import HeartbeatRepository


class HeartbeatService:
    """Emits this node's heartbeats and evaluates peer liveness.

    Behaviour arrives with the heartbeat milestone; this class currently
    only declares its collaborators.
    """

    def __init__(
        self,
        heartbeat_repository: HeartbeatRepository,
        config: HeartbeatConfig,
    ) -> None:
        self._heartbeat_repository = heartbeat_repository
        self._config = config
