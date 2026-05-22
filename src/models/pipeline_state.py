"""
Pipeline state management — tracks pipeline execution state.
Provides state persistence, checkpointing, and recovery
for long-running pipeline executions.
"""
import json
import logging
import time
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class PipelineCheckpoint:
    checkpoint_id: str
    pipeline_id: str
    stage: str  # "ingestion", "transformation", "quality", "loading"
    records_processed: int
    last_record_id: str
    timestamp: float = field(default_factory=time.time)
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"id": self.checkpoint_id, "pipeline": self.pipeline_id,
                "stage": self.stage, "records": self.records_processed,
                "last_id": self.last_record_id, "timestamp": self.timestamp}

    def serialize(self) -> str:
        return json.dumps(self.to_dict())

    @classmethod
    def deserialize(cls, data: str) -> "PipelineCheckpoint":
        d = json.loads(data)
        return cls(checkpoint_id=d["id"], pipeline_id=d["pipeline"],
                   stage=d["stage"], records_processed=d["records"],
                   last_record_id=d["last_id"], timestamp=d.get("timestamp", 0))


class PipelineStateManager:
    """Manages pipeline execution state and checkpoints."""

    def __init__(self):
        self.checkpoints: dict[str, list[PipelineCheckpoint]] = {}
        self.active_pipelines: dict[str, dict] = {}
        self.state_changes = 0
        logger.info("PipelineStateManager initialized")

    def start_pipeline(self, pipeline_id: str, config: dict | None = None):
        """Mark a pipeline as started."""
        self.active_pipelines[pipeline_id] = {
            "status": "running", "started_at": time.time(),
            "config": config or {}, "current_stage": "initialization",
        }
        self.state_changes += 1

    def update_stage(self, pipeline_id: str, stage: str):
        """Update the current stage of a running pipeline."""
        if pipeline_id in self.active_pipelines:
            self.active_pipelines[pipeline_id]["current_stage"] = stage
            self.state_changes += 1

    def save_checkpoint(self, checkpoint: PipelineCheckpoint):
        """Save a pipeline checkpoint."""
        pid = checkpoint.pipeline_id
        if pid not in self.checkpoints:
            self.checkpoints[pid] = []
        self.checkpoints[pid].append(checkpoint)
        self.state_changes += 1

    def get_latest_checkpoint(self, pipeline_id: str) -> PipelineCheckpoint | None:
        """Get the most recent checkpoint for a pipeline."""
        checkpoints = self.checkpoints.get(pipeline_id, [])
        return checkpoints[-1] if checkpoints else None

    def complete_pipeline(self, pipeline_id: str, status: str = "success"):
        """Mark a pipeline as completed."""
        if pipeline_id in self.active_pipelines:
            self.active_pipelines[pipeline_id]["status"] = status
            self.active_pipelines[pipeline_id]["completed_at"] = time.time()
            self.state_changes += 1

    def get_running_pipelines(self) -> list[str]:
        return [pid for pid, info in self.active_pipelines.items() if info["status"] == "running"]

    def get_pipeline_info(self, pipeline_id: str) -> dict | None:
        return self.active_pipelines.get(pipeline_id)

    def get_stats(self) -> dict[str, Any]:
        return {"active_pipelines": len(self.get_running_pipelines()),
                "total_checkpoints": sum(len(c) for c in self.checkpoints.values()),
                "state_changes": self.state_changes}
