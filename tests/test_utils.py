"""Tests for utility modules."""
import asyncio
import pytest
from src.utils.config_manager import ConfigManager, PipelineConfig
from src.utils.schema_registry import SchemaRegistry, SchemaDefinition
from src.utils.data_serializers import DataSerializer
from src.utils.retry_handler import RetryHandler, RetryPolicy, CircuitBreaker
from src.utils.metrics_collector import MetricsCollector


class TestConfigManager:
    def test_init(self):
        mgr = ConfigManager()
        assert len(mgr.configs) == 0
    def test_validate(self):
        mgr = ConfigManager()
        config = PipelineConfig(pipeline_id="test", sources=[{"id": "s1"}], targets=[{"id": "t1"}])
        errors = mgr.validate_config(config)
        assert len(errors) == 0
    def test_validate_missing_sources(self):
        mgr = ConfigManager()
        config = PipelineConfig(pipeline_id="test")
        errors = mgr.validate_config(config)
        assert "No sources defined" in errors
    def test_stats(self):
        mgr = ConfigManager()
        assert "configs_loaded" in mgr.get_stats()


class TestSchemaRegistry:
    def test_register(self):
        reg = SchemaRegistry()
        schema = SchemaDefinition(schema_id="user", version=1, fields={"name": "string", "age": "integer"}, required_fields=["name"])
        assert reg.register_schema(schema) == True
    def test_get_latest(self):
        reg = SchemaRegistry()
        reg.register_schema(SchemaDefinition(schema_id="user", version=1, fields={"name": "string"}))
        reg.register_schema(SchemaDefinition(schema_id="user", version=2, fields={"name": "string", "email": "string"}))
        latest = reg.get_latest("user")
        assert latest.version == 2
    def test_validate_record(self):
        reg = SchemaRegistry()
        reg.register_schema(SchemaDefinition(schema_id="user", version=1, fields={"name": "string"}, required_fields=["name"]))
        valid, errors = reg.validate_record({"name": "test"}, "user")
        assert valid == True
    def test_validate_missing_required(self):
        reg = SchemaRegistry()
        reg.register_schema(SchemaDefinition(schema_id="user", version=1, fields={"name": "string"}, required_fields=["name"]))
        valid, errors = reg.validate_record({}, "user")
        assert valid == False
    def test_stats(self):
        reg = SchemaRegistry()
        assert "schemas_registered" in reg.get_stats()


class TestDataSerializer:
    def test_json_roundtrip(self):
        ser = DataSerializer()
        data = [{"name": "test", "age": 25}]
        serialized = ser.serialize(data, "json")
        deserialized = ser.deserialize(serialized, "json")
        assert deserialized[0]["name"] == "test"
    def test_csv_roundtrip(self):
        ser = DataSerializer()
        data = [{"name": "test", "age": 25}]
        serialized = ser.serialize(data, "csv")
        deserialized = ser.deserialize(serialized, "csv")
        assert deserialized[0]["name"] == "test"
    def test_jsonl_roundtrip(self):
        ser = DataSerializer()
        data = [{"name": "a"}, {"name": "b"}]
        serialized = ser.serialize(data, "jsonl")
        deserialized = ser.deserialize(serialized, "jsonl")
        assert len(deserialized) == 2
    def test_detect_format(self):
        ser = DataSerializer()
        assert ser.detect_format(b'[{"a":1}]') == "json"
        assert ser.detect_format(b'name,age\ntest,25') == "csv"
    def test_stats(self):
        ser = DataSerializer()
        assert "serializations" in ser.get_stats()


class TestRetryHandler:
    def test_init(self):
        handler = RetryHandler()
        assert handler.total_retries == 0
    def test_circuit_breaker_closed(self):
        cb = CircuitBreaker()
        assert cb.allow_request() == True
    def test_circuit_breaker_opens(self):
        cb = CircuitBreaker(failure_threshold=2)
        cb.record_failure()
        cb.record_failure()
        assert cb.state == "open"
        assert cb.allow_request() == False
    def test_circuit_breaker_recovery(self):
        cb = CircuitBreaker(failure_threshold=1, recovery_timeout=0.01)
        cb.record_failure()
        assert cb.state == "open"
        import time
        time.sleep(0.02)
        assert cb.allow_request() == True
    def test_stats(self):
        handler = RetryHandler()
        assert "total_retries" in handler.get_stats()


class TestMetricsCollector:
    def test_init(self):
        mc = MetricsCollector()
        assert mc.total_points_collected == 0
    def test_record(self):
        mc = MetricsCollector()
        mc.record("latency", 100.0, "ms")
        assert mc.total_points_collected == 1
    def test_aggregate(self):
        mc = MetricsCollector()
        for v in [10, 20, 30, 40, 50]:
            mc.record("test", v)
        agg = mc.aggregate("test")
        assert agg.avg == 30.0
    def test_increment(self):
        mc = MetricsCollector()
        mc.increment("requests")
        mc.increment("requests", 5)
        assert mc.counters["requests"] == 6
    def test_gauge(self):
        mc = MetricsCollector()
        mc.set_gauge("cpu", 75.0)
        assert mc.gauges["cpu"] == 75.0
    def test_stats(self):
        mc = MetricsCollector()
        assert "total_points" in mc.get_stats()
