"""Translation of Redis client exceptions into the crawler's own hierarchy.

No ``redis`` exception is allowed past this module. Application code catches
:class:`~crawler.core.exceptions.PersistenceError` and never learns which
store is underneath — that is what makes the repository ports swappable.
"""

# Imported as a module: redis names two of these `ConnectionError` and
# `TimeoutError`, which shadow builtins when imported bare.
from redis import exceptions as redis_exceptions
from redis.exceptions import RedisError

from crawler.core.exceptions import PersistenceError

#: Failures worth retrying: the server was unreachable, slow, or still
#: loading its dataset. The command may well succeed moments later.
#: ``AuthenticationError`` subclasses ``ConnectionError`` but is a permanent
#: misconfiguration, so it is excluded explicitly.
_TRANSIENT_ERRORS: tuple[type[RedisError], ...] = (
    redis_exceptions.ConnectionError,
    redis_exceptions.TimeoutError,
    redis_exceptions.BusyLoadingError,
)


def is_transient(error: BaseException) -> bool:
    """Return whether ``error`` is a Redis failure worth retrying.

    Permanent faults — bad credentials, wrong types, malformed commands —
    return ``False``: retrying them only delays the inevitable error.
    """
    if isinstance(error, redis_exceptions.AuthenticationError):
        return False
    return isinstance(error, _TRANSIENT_ERRORS)


def translate(error: RedisError, operation: str) -> PersistenceError:
    """Return the :class:`PersistenceError` describing ``error``.

    Args:
        error: The client exception to translate.
        operation: Human-readable name of what was being attempted, so the
            message says which call failed rather than only why.
    """
    return PersistenceError(f"redis {operation} failed: {type(error).__name__}: {error}")
