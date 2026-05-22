"""
Pipeline analytics — performance analysis and optimization suggestions.
Analyzes pipeline execution patterns, identifies bottlenecks,
and suggests optimizations for throughput and reliability.
"""
import logging
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class Bottleneck:
    component: str
    metric: str
    current_value: float
    threshold: float
    impact: str  # "high", "medium", "low"
    suggestion: str

    def to_dict(self) -> dict[str, Any]:
        return {"component": self.component, "metric": self.metric,
                "current": self.current_value, "threshold": self.threshold,
                "impact": self.impact, "suggestion": self.suggestion}


@dataclass
class PipelineInsight:
    insight_id: str
    category: str  # "performance", "reliability", "cost", "data_quality"
    title: str
    description: str
    priority: str  # "critical", "high", "medium", "low"
    estimated_impact: str
    recommendation: str

    def to_dict(self) -> dict[str, Any]:
        return {"id": self.insight_id, "category": self.category,
                "title": self.title, "priority": self.priority,
                "recommendation": self.recommendation}


class PipelineAnalytics:
    """Analyzes pipeline performance and generates optimization insights."""

    THRESHOLDS = {
        "ingestion_latency_ms": 5000,
        "transformation_latency_ms": 10000,
        "quality_score_min": 0.95,
        "load_batch_size_min": 500,
        "error_rate_max": 0.01,
        "throughput_min_rps": 100,
    }

    def __init__(self):
        self.analyses_performed = 0
        self.execution_history: list[dict] = []
        self.insights_generated: list[PipelineInsight] = []
        logger.info("PipelineAnalytics initialized")

    def record_execution(self, pipeline_id: str, metrics: dict[str, Any]):
        """Record pipeline execution metrics for analysis."""
        self.execution_history.append({
            "pipeline_id": pipeline_id, "metrics": metrics,
            "timestamp": time.time(),
        })

    def analyze_performance(self) -> list[Bottleneck]:
        """Analyze pipeline performance and identify bottlenecks."""
        self.analyses_performed += 1
        bottlenecks = []
        if not self.execution_history:
            return bottlenecks
        recent = self.execution_history[-100:]
        # Analyze ingestion latency
        avg_ingestion = self._avg_metric(recent, "ingestion_latency_ms")
        if avg_ingestion > self.THRESHOLDS["ingestion_latency_ms"]:
            bottlenecks.append(Bottleneck(
                component="ingestion", metric="latency_ms",
                current_value=avg_ingestion,
                threshold=self.THRESHOLDS["ingestion_latency_ms"],
                impact="high",
                suggestion="Consider parallel ingestion, connection pooling, or batch optimization",
            ))
        # Analyze quality scores
        avg_quality = self._avg_metric(recent, "quality_score")
        if avg_quality < self.THRESHOLDS["quality_score_min"]:
            bottlenecks.append(Bottleneck(
                component="quality", metric="score",
                current_value=avg_quality,
                threshold=self.THRESHOLDS["quality_score_min"],
                impact="medium",
                suggestion="Review data source quality, add validation rules, fix upstream issues",
            ))
        # Analyze error rates
        avg_errors = self._avg_metric(recent, "error_rate")
        if avg_errors > self.THRESHOLDS["error_rate_max"]:
            bottlenecks.append(Bottleneck(
                component="pipeline", metric="error_rate",
                current_value=avg_errors,
                threshold=self.THRESHOLDS["error_rate_max"],
                impact="high",
                suggestion="Investigate error patterns, add retry logic, improve error handling",
            ))
        return bottlenecks

    def generate_insights(self) -> list[PipelineInsight]:
        """Generate actionable optimization insights."""
        self.analyses_performed += 1
        insights = []
        bottlenecks = self.analyze_performance()
        for i, bn in enumerate(bottlenecks):
            insight = PipelineInsight(
                insight_id=f"INSIGHT-{i+1:04d}",
                category="performance",
                title=f"{bn.component.title()} {bn.metric} exceeds threshold",
                description=f"Current: {bn.current_value:.2f} vs threshold: {bn.threshold:.2f}",
                priority=bn.impact,
                estimated_impact=f"~{((bn.current_value - bn.threshold) / bn.threshold * 100):.0f}% improvement possible",
                recommendation=bn.suggestion,
            )
            insights.append(insight)
        self.insights_generated.extend(insights)
        return insights

    def _avg_metric(self, executions: list[dict], metric: str) -> float:
        values = [e["metrics"].get(metric, 0) for e in executions if metric in e.get("metrics", {})]
        return sum(values) / len(values) if values else 0.0

    def get_throughput_stats(self) -> dict[str, Any]:
        if not self.execution_history:
            return {}
        recent = self.execution_history[-100:]
        durations = [e["metrics"].get("duration_seconds", 0) for e in recent]
        records = [e["metrics"].get("records_processed", 0) for e in recent]
        return {
            "avg_duration": sum(durations) / len(durations) if durations else 0,
            "total_records": sum(records),
            "avg_records_per_second": sum(records) / sum(durations) if sum(durations) > 0 else 0,
        }

    def get_stats(self) -> dict[str, Any]:
        return {"analyses_performed": self.analyses_performed,
                "executions_recorded": len(self.execution_history),
                "insights_generated": len(self.insights_generated)}
