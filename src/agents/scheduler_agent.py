"""
SchedulerAgent — Pipeline scheduling and dependency management.
Manages DAG-based pipeline execution with scheduling,
dependency resolution, backfill, and retry logic.
"""
import logging
import time
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class PipelineTask:
    task_id: str
    task_type: str
    schedule: str = ""
    dependencies: list[str] = field(default_factory=list)
    retry_count: int = 0
    max_retries: int = 3
    timeout_seconds: int = 3600
    status: str = "pending"
    last_run: float = 0.0
    next_run: float = 0.0
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"task_id": self.task_id, "type": self.task_type,
                "schedule": self.schedule, "status": self.status,
                "deps": self.dependencies, "retries": self.retry_count}


class SchedulerAgent:
    """Manages pipeline scheduling and task orchestration."""
    def __init__(self, config: dict[str, Any] | None = None):
        self.config = config or {}
        self.tasks_registered = 0
        self.tasks_executed = 0
        self.tasks_failed = 0
        self.tasks: dict[str, PipelineTask] = {}
        logger.info("SchedulerAgent initialized")

    def register_task(self, task: PipelineTask):
        self.tasks[task.task_id] = task
        self.tasks_registered += 1

    def unregister_task(self, task_id: str):
        if task_id in self.tasks:
            del self.tasks[task_id]

    def get_ready_tasks(self) -> list[PipelineTask]:
        """Get tasks whose dependencies are met and are ready to run."""
        ready = []
        now = time.time()
        for task in self.tasks.values():
            if task.status != "pending":
                continue
            deps_met = all(
                self.tasks.get(d, PipelineTask(d, "")).status == "completed"
                for d in task.dependencies
            )
            if deps_met and (task.next_run == 0 or now >= task.next_run):
                ready.append(task)
        return ready

    def mark_completed(self, task_id: str):
        if task_id in self.tasks:
            self.tasks[task_id].status = "completed"
            self.tasks[task_id].last_run = time.time()
            self.tasks_executed += 1

    def mark_failed(self, task_id: str):
        task = self.tasks.get(task_id)
        if task:
            task.retry_count += 1
            if task.retry_count < task.max_retries:
                task.status = "pending"
                task.next_run = time.time() + (task.retry_count * 60)
            else:
                task.status = "failed"
                self.tasks_failed += 1

    def reset_task(self, task_id: str):
        if task_id in self.tasks:
            self.tasks[task_id].status = "pending"
            self.tasks[task_id].retry_count = 0

    def get_execution_order(self) -> list[str]:
        """Topological sort of tasks based on dependencies."""
        visited = set()
        order = []
        def dfs(tid):
            if tid in visited:
                return
            visited.add(tid)
            task = self.tasks.get(tid)
            if task:
                for dep in task.dependencies:
                    dfs(dep)
                order.append(tid)
        for tid in self.tasks:
            dfs(tid)
        return order

    def get_task_status(self) -> dict[str, Any]:
        statuses = {}
        for t in self.tasks.values():
            statuses[t.status] = statuses.get(t.status, 0) + 1
        return {"total": len(self.tasks), "by_status": statuses}

    def get_stats(self) -> dict[str, Any]:
        return {"tasks_registered": self.tasks_registered, "tasks_executed": self.tasks_executed,
                "tasks_failed": self.tasks_failed}
