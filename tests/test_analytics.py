"""Tests for PipelineAnalytics."""
import pytest
from src.utils.pipeline_analytics import PipelineAnalytics, Bottleneck, PipelineInsight


class TestPipelineAnalytics:
    def test_init(self):
        analytics = PipelineAnalytics()
        assert analytics.analyses_performed == 0

    def test_record_execution(self):
        analytics = PipelineAnalytics()
        analytics.record_execution("p1", {"duration_seconds": 10, "records_processed": 1000})
        assert len(analytics.execution_history) == 1

    def test_analyze_empty(self):
        analytics = PipelineAnalytics()
        bottlenecks = analytics.analyze_performance()
        assert bottlenecks == []

    def test_analyze_with_bottleneck(self):
        analytics = PipelineAnalytics()
        for _ in range(10):
            analytics.record_execution("p1", {"ingestion_latency_ms": 10000, "quality_score": 0.8})
        bottlenecks = analytics.analyze_performance()
        assert len(bottlenecks) >= 1

    def test_generate_insights(self):
        analytics = PipelineAnalytics()
        for _ in range(10):
            analytics.record_execution("p1", {"ingestion_latency_ms": 10000, "quality_score": 0.8, "error_rate": 0.05})
        insights = analytics.generate_insights()
        assert len(insights) >= 1

    def test_throughput_stats(self):
        analytics = PipelineAnalytics()
        analytics.record_execution("p1", {"duration_seconds": 10, "records_processed": 1000})
        stats = analytics.get_throughput_stats()
        assert stats["total_records"] == 1000

    def test_stats(self):
        analytics = PipelineAnalytics()
        stats = analytics.get_stats()
        assert "analyses_performed" in stats
        assert "executions_recorded" in stats
