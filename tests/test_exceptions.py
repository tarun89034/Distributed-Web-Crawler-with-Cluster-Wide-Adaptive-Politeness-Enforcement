"""Tests for the exception hierarchy."""

import pytest

from crawler.core.exceptions import (
    BloomFilterError,
    ConfigurationError,
    CrawlerError,
    FrontierError,
    FrontierFullError,
    HashRingError,
    HeartbeatError,
    NetworkError,
    OwnershipError,
    PersistenceError,
    RateLimiterError,
    ValidationError,
)

ALL_ERRORS = [
    BloomFilterError,
    ConfigurationError,
    FrontierError,
    FrontierFullError,
    HashRingError,
    HeartbeatError,
    NetworkError,
    OwnershipError,
    PersistenceError,
    RateLimiterError,
    ValidationError,
]


@pytest.mark.parametrize("error_type", ALL_ERRORS)
def test_every_error_derives_from_crawler_error(error_type: type[CrawlerError]) -> None:
    assert issubclass(error_type, CrawlerError)
    assert issubclass(error_type, Exception)


@pytest.mark.parametrize("error_type", ALL_ERRORS)
def test_errors_carry_their_message(error_type: type[CrawlerError]) -> None:
    error = error_type("something went wrong")
    assert error.message == "something went wrong"
    assert str(error) == "something went wrong"


def test_catching_the_base_captures_specific_errors() -> None:
    with pytest.raises(CrawlerError):
        raise OwnershipError("domain is owned by another node")


def test_specific_errors_are_distinguishable() -> None:
    try:
        raise NetworkError("connection reset")
    except PersistenceError:  # pragma: no cover - must not match
        pytest.fail("NetworkError must not be caught as PersistenceError")
    except NetworkError as exc:
        assert exc.message == "connection reset"
