"""Tests for ReportingAgent."""
import pytest
from src.agents.reporting_agent import ReportingAgent, PipelineReport


class TestReportingAgent:
    def test_initialization(self):
        agent = ReportingAgent()
        assert agent.reports_generated == 0

    def test_log_execution(self):
        agent = ReportingAgent()
        agent.log_execution("task1", "success", 1.5, 1000)
        assert len(agent.execution_log) == 1

    def test_execution_report(self):
        agent = ReportingAgent()
        agent.log_execution("t1", "success", 1.5, 1000)
        agent.log_execution("t2", "failed", 0.5, 0, errors=1)
        report = agent.generate_execution_report()
        assert report.summary["total_tasks"] == 2
        assert report.summary["successful"] == 1

    def test_quality_report(self):
        agent = ReportingAgent()
        report = agent.generate_quality_report([0.95, 0.88, 0.92])
        assert report.summary["datasets_checked"] == 3
        assert report.summary["avg_quality"] > 0.9

    def test_lineage_report(self):
        agent = ReportingAgent()
        agent.log_lineage("api_source", "postgres", 1000, ["clean", "normalize"])
        report = agent.generate_lineage_report()
        assert report.summary["unique_sources"] == 1

    def test_stats(self):
        agent = ReportingAgent()
        stats = agent.get_stats()
        assert "reports_generated" in stats
        assert "executions_logged" in stats
        assert "lineage_entries" in stats
