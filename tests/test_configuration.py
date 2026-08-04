"""Tests for configuration loading, defaults, validation, and immutability."""

import dataclasses

import pytest

from crawler.core.config import (
    ApplicationConfig,
    ConfigLoader,
    LogFormat,
    MappingConfigSource,
)
from crawler.core.exceptions import ConfigurationError, CrawlerError


def load(values: dict[str, str]) -> ApplicationConfig:
    return ConfigLoader(MappingConfigSource(values)).load()


class TestDefaults:
    def test_loads_with_empty_source(self) -> None:
        config = load({})
        assert config.crawler.node_id == "node-local"
        assert config.crawler.max_depth == 6
        assert config.redis.host == "localhost"
        assert config.redis.port == 6379
        assert config.redis.password is None
        assert config.bloom_filter.false_positive_rate == 0.001
        assert config.hash_ring.virtual_nodes_per_node == 128
        assert config.frontier.max_size == 100_000
        assert config.frontier.aging_interval_cycles == 100
        assert config.rate_limiter.default_requests_per_second == 1.0
        assert config.logging.level == "INFO"
        assert config.logging.format is LogFormat.JSON

    def test_heartbeat_defaults_are_consistent(self) -> None:
        config = load({})
        assert config.heartbeat.liveness_timeout_seconds > config.heartbeat.interval_seconds


class TestOverrides:
    def test_typed_overrides_are_applied(self) -> None:
        config = load(
            {
                "CRAWLER_NODE_ID": "node-a",
                "CRAWLER_MAX_DEPTH": "3",
                "CRAWLER_REDIS_PORT": "6380",
                "CRAWLER_REDIS_PASSWORD": "secret",
                "CRAWLER_HEARTBEAT_INTERVAL_SECONDS": "2.5",
                "CRAWLER_HEARTBEAT_LIVENESS_TIMEOUT_SECONDS": "10",
                "CRAWLER_HASH_RING_VIRTUAL_NODES": "256",
                "CRAWLER_FRONTIER_MAX_SIZE": "500",
                "CRAWLER_FRONTIER_AGING_INTERVAL": "7",
                "CRAWLER_LOG_LEVEL": "debug",
                "CRAWLER_LOG_FORMAT": "text",
            }
        )
        assert config.hash_ring.virtual_nodes_per_node == 256
        assert config.frontier.max_size == 500
        assert config.frontier.aging_interval_cycles == 7
        assert config.crawler.node_id == "node-a"
        assert config.crawler.max_depth == 3
        assert config.redis.port == 6380
        assert config.redis.password == "secret"
        assert config.heartbeat.interval_seconds == 2.5
        assert config.logging.level == "DEBUG"
        assert config.logging.format is LogFormat.TEXT


class TestValidation:
    def test_unparseable_int_raises_with_key_name(self) -> None:
        with pytest.raises(ConfigurationError, match="CRAWLER_MAX_DEPTH"):
            load({"CRAWLER_MAX_DEPTH": "not-a-number"})

    def test_port_out_of_range_is_rejected(self) -> None:
        with pytest.raises(ConfigurationError, match="port"):
            load({"CRAWLER_REDIS_PORT": "70000"})

    def test_liveness_timeout_must_exceed_interval(self) -> None:
        with pytest.raises(ConfigurationError, match="liveness"):
            load(
                {
                    "CRAWLER_HEARTBEAT_INTERVAL_SECONDS": "10",
                    "CRAWLER_HEARTBEAT_LIVENESS_TIMEOUT_SECONDS": "5",
                }
            )

    def test_bloom_false_positive_rate_must_be_a_probability(self) -> None:
        with pytest.raises(ConfigurationError, match="false_positive_rate"):
            load({"CRAWLER_BLOOM_FALSE_POSITIVE_RATE": "1.5"})

    @pytest.mark.parametrize("value", ["0", "-1", "65537"])
    def test_virtual_node_count_out_of_range_is_rejected(self, value: str) -> None:
        with pytest.raises(ConfigurationError, match="virtual_nodes_per_node"):
            load({"CRAWLER_HASH_RING_VIRTUAL_NODES": value})

    @pytest.mark.parametrize("value", ["0", "-5"])
    def test_frontier_max_size_must_be_positive(self, value: str) -> None:
        with pytest.raises(ConfigurationError, match="max_size"):
            load({"CRAWLER_FRONTIER_MAX_SIZE": value})

    @pytest.mark.parametrize("value", ["0", "-1"])
    def test_frontier_aging_interval_must_be_positive(self, value: str) -> None:
        with pytest.raises(ConfigurationError, match="aging_interval_cycles"):
            load({"CRAWLER_FRONTIER_AGING_INTERVAL": value})

    def test_unknown_log_level_is_rejected(self) -> None:
        with pytest.raises(ConfigurationError, match="log level"):
            load({"CRAWLER_LOG_LEVEL": "verbose"})

    def test_unknown_log_format_is_rejected(self) -> None:
        with pytest.raises(ConfigurationError, match="CRAWLER_LOG_FORMAT"):
            load({"CRAWLER_LOG_FORMAT": "xml"})

    def test_configuration_error_is_a_crawler_error(self) -> None:
        with pytest.raises(CrawlerError):
            load({"CRAWLER_MAX_DEPTH": "nope"})


class TestImmutability:
    def test_sections_are_frozen(self) -> None:
        config = load({})
        with pytest.raises(dataclasses.FrozenInstanceError):
            config.redis.port = 1234  # type: ignore[misc]

    def test_aggregate_is_frozen(self) -> None:
        config = load({})
        with pytest.raises(dataclasses.FrozenInstanceError):
            config.redis = config.redis  # type: ignore[misc]
