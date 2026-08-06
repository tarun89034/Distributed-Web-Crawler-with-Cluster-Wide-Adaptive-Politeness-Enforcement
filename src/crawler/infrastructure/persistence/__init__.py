"""Redis-backed coordination adapters.

Implements the repository ports against Redis. Redis is a *coordination*
store here: it holds cluster membership, liveness signals, and per-domain
rate state. It never decides ownership — see ``docs/Architecture.md``.

Everything in this package is asynchronous, translates ``redis`` exceptions
into :class:`~crawler.core.exceptions.PersistenceError`, and retries only
transient failures.
"""

from crawler.infrastructure.persistence.bloom_filter import MAX_BIT_ARRAY_SIZE, BloomFilter
from crawler.infrastructure.persistence.bloom_repository import RedisBloomRepository
from crawler.infrastructure.persistence.connection import RedisConnectionProvider
from crawler.infrastructure.persistence.errors import is_transient, translate
from crawler.infrastructure.persistence.frontier_store import (
    FRONTIER_SCHEMA_VERSION,
    RecoveryResult,
    SqliteFrontierStore,
)
from crawler.infrastructure.persistence.heartbeat_repository import RedisHeartbeatRepository
from crawler.infrastructure.persistence.keys import (
    DOMAIN_RATE_PREFIX,
    HEARTBEAT_PREFIX,
    HEARTBEAT_SCAN_PATTERN,
    RING_NODES_KEY,
    domain_rate_key,
    heartbeat_key,
    node_id_from_heartbeat_key,
)
from crawler.infrastructure.persistence.rate_repository import RedisRateRepository
from crawler.infrastructure.persistence.retry import RetryPolicy, run_with_retry
from crawler.infrastructure.persistence.ring_repository import RedisOwnershipRepository
from crawler.infrastructure.persistence.serialization import (
    SCHEMA_VERSION,
    decode_heartbeat,
    decode_rate_state,
    encode_heartbeat,
    encode_rate_state,
)

__all__ = [
    "DOMAIN_RATE_PREFIX",
    "FRONTIER_SCHEMA_VERSION",
    "HEARTBEAT_PREFIX",
    "HEARTBEAT_SCAN_PATTERN",
    "MAX_BIT_ARRAY_SIZE",
    "RING_NODES_KEY",
    "SCHEMA_VERSION",
    "BloomFilter",
    "RecoveryResult",
    "RedisBloomRepository",
    "RedisConnectionProvider",
    "RedisHeartbeatRepository",
    "RedisOwnershipRepository",
    "RedisRateRepository",
    "RetryPolicy",
    "SqliteFrontierStore",
    "decode_heartbeat",
    "decode_rate_state",
    "domain_rate_key",
    "encode_heartbeat",
    "encode_rate_state",
    "heartbeat_key",
    "is_transient",
    "node_id_from_heartbeat_key",
    "run_with_retry",
    "translate",
]
