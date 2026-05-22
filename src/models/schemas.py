"""Data models and schemas for DataPipelineAI."""
from dataclasses import dataclass, field
from typing import Any


@dataclass
class PipelineRecord:
    """A single data record flowing through the pipeline."""
    record_id: str
    source_id: str
    data: dict[str, Any]
    timestamp: float = 0.0
    metadata: dict[str, Any] = field(default_factory=dict)
    quality_score: float = 1.0
    transformations_applied: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {"id": self.record_id, "source": self.source_id, "data": self.data,
                "quality": self.quality_score, "transforms": self.transformations_applied}


@dataclass
class PipelineRun:
    """Represents a single pipeline execution."""
    run_id: str
    pipeline_id: str
    status: str = "pending"  # "pending", "running", "success", "failed", "partial"
    started_at: float = 0.0
    completed_at: float = 0.0
    records_processed: int = 0
    errors: list[str] = field(default_factory=list)
    duration_seconds: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {"run_id": self.run_id, "pipeline": self.pipeline_id,
                "status": self.status, "records": self.records_processed,
                "duration": self.duration_seconds, "errors": len(self.errors)}
