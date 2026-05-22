"""DataPipelineAI Orchestrator — Coordinates all 7 pipeline agents."""
import asyncio
import logging
import time
from typing import Any
from .agents.ingestion_agent import IngestionAgent, DataSource, IngestionResult
from .agents.transformation_agent import TransformationAgent, TransformationRule, TransformationResult
from .agents.quality_agent import QualityAgent, QualityRule, QualityReport
from .agents.loading_agent import LoadingAgent, LoadTarget, LoadResult
from .agents.scheduler_agent import SchedulerAgent, PipelineTask
from .agents.monitor_agent import MonitorAgent
from .agents.reporting_agent import ReportingAgent

logger = logging.getLogger(__name__)


class PipelineOrchestrator:
    """Coordinates all 7 agents into a unified data pipeline."""

    def __init__(self, config: dict[str, Any] | None = None):
        self.config = config or {}
        self.ingestion = IngestionAgent(config)
        self.transformation = TransformationAgent(config)
        self.quality = QualityAgent(config)
        self.loading = LoadingAgent(config)
        self.scheduler = SchedulerAgent(config)
        self.monitor = MonitorAgent(config)
        self.reporting = ReportingAgent(config)
        self.pipelines_executed = 0
        logger.info("PipelineOrchestrator initialized with 7 agents")

    async def run_pipeline(self, source_ids: list[str], target_ids: list[str],
                           pipeline_id: str = "default") -> dict[str, Any]:
        """Execute a full data pipeline: ingest -> transform -> validate -> load."""
        self.pipelines_executed += 1
        start = time.time()
        errors = []

        # Step 1: Ingest from all sources
        all_data = []
        ingestion_results = []
        for sid in source_ids:
            result = await self.ingestion.ingest(sid)
            ingestion_results.append(result)
            self.monitor.record_metric(f"ingestion.{sid}.records", result.records_ingested)
            if result.status == "failed":
                errors.append(f"Ingestion failed for {sid}: {result.errors}")

        # Step 2: Transform
        transformed, tx_result = self.transformation.transform(all_data)
        self.monitor.record_metric("transformation.input", tx_result.records_input)
        self.monitor.record_metric("transformation.output", tx_result.records_output)

        # Step 3: Quality check
        quality_report = self.quality.validate(transformed)
        self.monitor.record_metric("quality.score", quality_report.quality_score)

        # Step 4: Load to all targets
        load_results = []
        for tid in target_ids:
            lr = await self.loading.load(transformed, tid)
            load_results.append(lr)
            self.monitor.record_metric(f"loading.{tid}.records", lr.records_loaded)

        # Step 5: Log execution and lineage
        duration = round(time.time() - start, 2)
        self.reporting.log_execution(pipeline_id, "success" if not errors else "partial",
                                     duration, len(transformed))
        for sid in source_ids:
            for tid in target_ids:
                self.reporting.log_lineage(sid, tid, len(transformed), ["transform", "validate"])

        return {
            "pipeline_id": pipeline_id, "duration": duration, "agents_used": 7,
            "records_ingested": sum(r.records_ingested for r in ingestion_results),
            "records_transformed": tx_result.records_output,
            "quality_score": quality_report.quality_score,
            "load_results": [r.to_dict() for r in load_results],
            "errors": errors,
        }

    def get_status(self) -> dict[str, Any]:
        """Get comprehensive system status from all agents."""
        return {
            "pipelines_executed": self.pipelines_executed,
            "agents": {
                "ingestion": self.ingestion.get_stats(),
                "transformation": self.transformation.get_stats(),
                "quality": self.quality.get_stats(),
                "loading": self.loading.get_stats(),
                "scheduler": self.scheduler.get_stats(),
                "monitor": self.monitor.get_stats(),
                "reporting": self.reporting.get_stats(),
            },
        }

    def get_health_check(self) -> dict[str, Any]:
        """Quick health check of all agents."""
        violations = self.monitor.check_slas()
        return {
            "healthy": len(violations) == 0,
            "sla_violations": len(violations),
            "active_metrics": len(self.monitor.metric_buffer),
        }
