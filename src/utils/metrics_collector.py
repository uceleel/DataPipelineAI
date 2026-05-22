"""
Metrics collector — aggregated metrics for pipeline monitoring.
Collects, aggregates, and exposes pipeline metrics for dashboards
and alerting systems.
"""
import logging
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class MetricPoint:
    name: str
    value: float
    timestamp: float
    tags: dict[str, str] = field(default_factory=dict)
    unit: str = ""


@dataclass
class AggregatedMetric:
    name: str
    count: int
    sum: float
    min: float
    max: float
    avg: float
    p50: float
    p95: float
    p99: float
    period_start: float
    period_end: float

    def to_dict(self) -> dict[str, Any]:
        return {"name": self.name, "count": self.count, "avg": round(self.avg, 4),
                "min": self.min, "max": self.max, "p95": round(self.p95, 4)}


class MetricsCollector:
    """Collects and aggregates pipeline metrics."""

    def __init__(self, retention_seconds: int = 3600):
        self.retention_seconds = retention_seconds
        self.metrics: dict[str, list[MetricPoint]] = defaultdict(list)
        self.counters: dict[str, int] = defaultdict(int)
        self.gauges: dict[str, float] = {}
        self.total_points_collected = 0
        logger.info("MetricsCollector initialized")

    def record(self, name: str, value: float, unit: str = "", tags: dict | None = None):
        """Record a metric data point."""
        point = MetricPoint(name=name, value=value, timestamp=time.time(),
                           tags=tags or {}, unit=unit)
        self.metrics[name].append(point)
        self.total_points_collected += 1
        self._cleanup_old(name)

    def increment(self, name: str, amount: int = 1):
        """Increment a counter metric."""
        self.counters[name] += amount

    def set_gauge(self, name: str, value: float):
        """Set a gauge metric value."""
        self.gauges[name] = value

    def _cleanup_old(self, name: str):
        cutoff = time.time() - self.retention_seconds
        self.metrics[name] = [m for m in self.metrics[name] if m.timestamp > cutoff]

    def aggregate(self, name: str, period_seconds: int = 300) -> AggregatedMetric | None:
        """Aggregate metric points over a time period."""
        points = self.metrics.get(name, [])
        if not points:
            return None
        cutoff = time.time() - period_seconds
        recent = [p.value for p in points if p.timestamp > cutoff]
        if not recent:
            return None
        recent.sort()
        count = len(recent)
        p50_idx = int(count * 0.5)
        p95_idx = int(count * 0.95)
        p99_idx = int(count * 0.99)
        return AggregatedMetric(
            name=name, count=count, sum=sum(recent),
            min=min(recent), max=max(recent), avg=sum(recent)/count,
            p50=recent[p50_idx], p95=recent[min(p95_idx, count-1)],
            p99=recent[min(p99_idx, count-1)],
            period_start=cutoff, period_end=time.time(),
        )

    def get_all_gauges(self) -> dict[str, float]:
        return dict(self.gauges)

    def get_all_counters(self) -> dict[str, int]:
        return dict(self.counters)

    def get_stats(self) -> dict[str, Any]:
        return {"total_points": self.total_points_collected, "active_metrics": len(self.metrics),
                "counters": len(self.counters), "gauges": len(self.gauges)}
