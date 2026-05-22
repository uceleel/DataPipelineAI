"""
ReportingAgent — Pipeline analytics and performance reporting.
Generates execution reports, data lineage tracking, quality trends,
and operational dashboards for pipeline monitoring.
"""
import logging
import time
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class PipelineReport:
    report_id: str
    report_type: str  # "execution", "quality", "lineage", "performance"
    period_start: float
    period_end: float
    summary: dict[str, Any] = field(default_factory=dict)
    details: list[dict] = field(default_factory=list)
    generated_at: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return {"report_id": self.report_id, "type": self.report_type,
                "summary": self.summary, "detail_count": len(self.details)}


class ReportingAgent:
    """Generates pipeline analytics and performance reports."""
    def __init__(self, config: dict[str, Any] | None = None):
        self.config = config or {}
        self.reports_generated = 0
        self.execution_log: list[dict] = []
        self.lineage_entries: list[dict] = []
        logger.info("ReportingAgent initialized")

    def log_execution(self, task_id: str, status: str, duration: float,
                       records_processed: int = 0, errors: int = 0):
        """Log a task execution for reporting."""
        self.execution_log.append({"task_id": task_id, "status": status, "duration": duration,
                                   "records": records_processed, "errors": errors, "timestamp": time.time()})

    def log_lineage(self, source: str, target: str, records: int, transformations: list[str]):
        """Log data lineage for tracking."""
        self.lineage_entries.append({"source": source, "target": target,
                                     "records": records, "transformations": transformations,
                                     "timestamp": time.time()})

    def generate_execution_report(self, period_hours: int = 24) -> PipelineReport:
        """Generate execution report for the given time period."""
        self.reports_generated += 1
        cutoff = time.time() - (period_hours * 3600)
        recent = [e for e in self.execution_log if e["timestamp"] > cutoff]
        total = len(recent)
        successful = sum(1 for e in recent if e["status"] == "success")
        failed = sum(1 for e in recent if e["status"] == "failed")
        durations = [e["duration"] for e in recent]
        return PipelineReport(
            report_id=f"EXEC-{self.reports_generated:06d}", report_type="execution",
            period_start=cutoff, period_end=time.time(),
            summary={"total_tasks": total, "successful": successful, "failed": failed,
                     "success_rate": round(successful / max(total, 1), 3),
                     "avg_duration": round(sum(durations) / max(len(durations), 1), 3),
                     "total_records": sum(e["records"] for e in recent)},
            details=recent[:100],
        )

    def generate_quality_report(self, quality_scores: list[float]) -> PipelineReport:
        """Generate quality trend report."""
        self.reports_generated += 1
        avg = sum(quality_scores) / max(len(quality_scores), 1)
        return PipelineReport(
            report_id=f"QUAL-{self.reports_generated:06d}", report_type="quality",
            period_start=0, period_end=time.time(),
            summary={"datasets_checked": len(quality_scores), "avg_quality": round(avg, 4),
                     "min_quality": round(min(quality_scores), 4) if quality_scores else 0,
                     "max_quality": round(max(quality_scores), 4) if quality_scores else 0},
        )

    def generate_lineage_report(self) -> PipelineReport:
        """Generate data lineage report."""
        self.reports_generated += 1
        sources = set(e["source"] for e in self.lineage_entries)
        targets = set(e["target"] for e in self.lineage_entries)
        return PipelineReport(
            report_id=f"LINE-{self.reports_generated:06d}", report_type="lineage",
            period_start=0, period_end=time.time(),
            summary={"unique_sources": len(sources), "unique_targets": len(targets),
                     "total_flows": len(self.lineage_entries)},
            details=self.lineage_entries[-50:],
        )

    def get_stats(self) -> dict[str, Any]:
        return {"reports_generated": self.reports_generated, "executions_logged": len(self.execution_log),
                "lineage_entries": len(self.lineage_entries)}
