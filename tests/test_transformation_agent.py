"""Tests for TransformationAgent."""
import pytest
from src.agents.transformation_agent import TransformationAgent, TransformationRule, TransformationResult


class TestTransformationAgent:
    def test_initialization(self):
        agent = TransformationAgent()
        assert agent.transformations_applied == 0
        assert len(agent.rules) == 0

    def test_add_rule(self):
        agent = TransformationAgent()
        rule = TransformationRule(rule_id="r1", rule_type="clean", source_field="name", operation="trim")
        agent.add_rule(rule)
        assert len(agent.rules) == 1

    def test_transform_trim(self):
        agent = TransformationAgent()
        agent.add_rule(TransformationRule("r1", "clean", "name", operation="trim"))
        data = [{"name": "  hello  ", "value": 1}]
        result, report = agent.transform(data)
        assert result[0]["name"] == "hello"
        assert report.records_output == 1

    def test_transform_lowercase(self):
        agent = TransformationAgent()
        agent.add_rule(TransformationRule("r1", "clean", "name", operation="lowercase"))
        data = [{"name": "HELLO"}]
        result, report = agent.transform(data)
        assert result[0]["name"] == "hello"

    def test_deduplicate(self):
        agent = TransformationAgent()
        data = [{"id": 1, "v": "a"}, {"id": 1, "v": "b"}, {"id": 2, "v": "c"}]
        result = agent.deduplicate(data, ["id"])
        assert len(result) == 2

    def test_filter_not_null(self):
        agent = TransformationAgent()
        agent.add_rule(TransformationRule("r1", "filter", "name", operation="not_null"))
        data = [{"name": "test"}, {"name": None}, {"name": "ok"}]
        result, report = agent.transform(data)
        assert report.records_dropped == 1

    def test_stats(self):
        agent = TransformationAgent()
        stats = agent.get_stats()
        assert "transformations_applied" in stats
        assert "records_processed" in stats
        assert "rules_loaded" in stats
