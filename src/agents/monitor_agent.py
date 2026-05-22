"""
MonitorAgent — Pipeline health monitoring and SLA tracking.
Tracks pipeline execution metrics, detects stalled tasks,
monitors resource usage, and alerts on SLA violations.
"""
import logging
import time
from dataclasses import dataclass, field
from typing import Any
from collections import defaultdict

logger = logging.getLogger(__name__)


@dataclass
class SLAViolation:
    violation_id: str
    task_id: str
    sla_type: str
    threshold: float
    actual: float
    severity: str
    timestamp: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return {"id": self.violation_id, "task": self.task_id,
                "type": self.sla_type, "threshold": self.threshold,
                "actual": self.actual, "severity": self.severity}


class MonitorAgent:
    """Monitors pipeline health, performance, and SLA compliance."""
    def __init__(self, config: dict[str, Any] | None = None):
        self.config = config or {}
        self.metrics_collected = 0
        self.violations_detected = 0
        self.sla_rules: dict[str, dict] = {}
        self.metric_buffer: dict[str, list[float]] = defaultdict(list)
        self.violations: list[SLAViolation] = []
        self.alerts: list[dict] = []
        logger.info("MonitorAgent initialized")

    def record_metric(self, name: str, value: float, unit: str = "", tags: dict | None = None):
        """Record a pipeline metric value."""
        self.metrics_collected += 1
        self.metric_buffer[name].append(value)
        if len(self.metric_buffer[name]) > 10000:
            self.metric_buffer[name] = self.metric_buffer[name][-5000:]
        # Auto-check SLA if rule exists
        if name in self.sla_rules:
            rule = self.sla_rules[name]
            violated = (rule["comparison"] == "lt" and value > rule["threshold"]) or                        (rule["comparison"] == "gt" and value < rule["threshold"])
            if violated:
                self.violations_detected += 1
                v = SLAViolation(
                    violation_id=f"SLA-{self.violations_detected:06d}",
                    task_id=name, sla_type="threshold",
                    threshold=rule["threshold"], actual=value,
                    severity="high" if abs(value - rule["threshold"]) > rule["threshold"] * 0.5 else "medium",
                )
                self.violations.append(v)
                self.alerts.append({"type": "sla_violation", "metric": name, "value": value, "threshold": rule["threshold"]})

    def set_sla(self, metric_name: str, threshold: float, comparison: str = "lt"):
        self.sla_rules[metric_name] = {"threshold": threshold, "comparison": comparison}

    def check_slas(self) -> list[SLAViolation]:
        """Check all SLA rules against current metric values."""
        violations = []
        for metric_name, rule in self.sla_rules.items():
            values = self.metric_buffer.get(metric_name, [])
            if not values:
                continue
            latest = values[-1]
            violated = (rule["comparison"] == "lt" and latest > rule["threshold"]) or                        (rule["comparison"] == "gt" and latest < rule["threshold"])
            if violated:
                self.violations_detected += 1
                v = SLAViolation(
                    violation_id=f"SLA-{self.violations_detected:06d}",
                    task_id=metric_name, sla_type="threshold",
                    threshold=rule["threshold"], actual=latest,
                    severity="high" if abs(latest - rule["threshold"]) > rule["threshold"] * 0.5 else "medium",
                )
                violations.append(v)
                self.violations.append(v)
        return violations

    def get_metric_stats(self, name: str) -> dict[str, float]:
        values = self.metric_buffer.get(name, [])
        if not values:
            return {}
        return {"count": len(values), "min": min(values), "max": max(values),
                "avg": round(sum(values)/len(values), 4), "latest": values[-1]}

    def get_all_metrics(self) -> dict[str, dict]:
        return {name: self.get_metric_stats(name) for name in self.metric_buffer}

    def get_stats(self) -> dict[str, Any]:
        return {"metrics_collected": self.metrics_collected, "violations_detected": self.violations_detected,
                "sla_rules": len(self.sla_rules), "active_metrics": len(self.metric_buffer)}
