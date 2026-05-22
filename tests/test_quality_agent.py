"""Tests for QualityAgent."""
import pytest
from src.agents.quality_agent import QualityAgent, QualityRule, QualityReport


class TestQualityAgent:
    def test_initialization(self):
        agent = QualityAgent()
        assert agent.validations_performed == 0

    def test_validate_not_null(self):
        agent = QualityAgent()
        agent.add_rule(QualityRule("q1", "completeness", "name", "not_null"))
        data = [{"name": "test"}, {"name": None}]
        report = agent.validate(data)
        assert report.invalid_records == 1
        assert report.quality_score < 1.0

    def test_validate_min_value(self):
        agent = QualityAgent()
        agent.add_rule(QualityRule("q1", "accuracy", "age", "min_value", parameters={"min": 0}))
        data = [{"age": 25}, {"age": -5}]
        report = agent.validate(data)
        assert report.invalid_records == 1

    def test_validate_regex(self):
        agent = QualityAgent()
        agent.add_rule(QualityRule("q1", "schema", "email", "regex", parameters={"pattern": r".+@.+\..+"}))
        data = [{"email": "test@example.com"}, {"email": "invalid"}]
        report = agent.validate(data)
        assert report.invalid_records == 1

    def test_validate_in_set(self):
        agent = QualityAgent()
        agent.add_rule(QualityRule("q1", "consistency", "status", "in_set", parameters={"values": ["active", "inactive"]}))
        data = [{"status": "active"}, {"status": "deleted"}]
        report = agent.validate(data)
        assert report.invalid_records == 1

    def test_auto_detect_schema(self):
        agent = QualityAgent()
        schema = agent.auto_detect_schema([{"name": "test", "age": 25, "active": True}])
        assert schema["name"] == "string"
        assert schema["age"] == "integer"
        assert schema["active"] == "boolean"

    def test_stats(self):
        agent = QualityAgent()
        stats = agent.get_stats()
        assert "validations_performed" in stats
        assert "total_records_checked" in stats
        assert "rules_loaded" in stats
