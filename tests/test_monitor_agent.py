"""Tests for MonitorAgent."""
import pytest
from src.agents.monitor_agent import MonitorAgent, SLAViolation


class TestMonitorAgent:
    def test_initialization(self):
        agent = MonitorAgent()
        assert agent.metrics_collected == 0

    def test_record_metric(self):
        agent = MonitorAgent()
        agent.record_metric("cpu_usage", 85.0, "%")
        assert agent.metrics_collected == 1

    def test_set_sla(self):
        agent = MonitorAgent()
        agent.set_sla("latency", 100.0, "lt")
        assert "latency" in agent.sla_rules

    def test_sla_violation(self):
        agent = MonitorAgent()
        agent.set_sla("latency", 100.0, "lt")
        agent.record_metric("latency", 150.0, "ms")
        assert agent.violations_detected == 1

    def test_sla_no_violation(self):
        agent = MonitorAgent()
        agent.set_sla("latency", 200.0, "lt")
        agent.record_metric("latency", 50.0, "ms")
        assert agent.violations_detected == 0

    def test_metric_stats(self):
        agent = MonitorAgent()
        for v in [10, 20, 30]:
            agent.record_metric("test_metric", v)
        stats = agent.get_metric_stats("test_metric")
        assert stats["min"] == 10
        assert stats["max"] == 30
        assert stats["avg"] == 20

    def test_stats(self):
        agent = MonitorAgent()
        stats = agent.get_stats()
        assert "metrics_collected" in stats
        assert "violations_detected" in stats
        assert "sla_rules" in stats
