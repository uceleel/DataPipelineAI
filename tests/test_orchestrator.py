"""Tests for PipelineOrchestrator."""
import asyncio
import pytest
from src.orchestrator import PipelineOrchestrator


class TestPipelineOrchestrator:
    def test_initialization(self):
        orch = PipelineOrchestrator()
        assert orch.pipelines_executed == 0

    def test_system_status(self):
        orch = PipelineOrchestrator()
        status = orch.get_status()
        assert len(status["agents"]) == 7
        assert "ingestion" in status["agents"]

    def test_health_check(self):
        orch = PipelineOrchestrator()
        health = orch.get_health_check()
        assert "healthy" in health

    @pytest.mark.asyncio
    async def test_run_pipeline(self):
        orch = PipelineOrchestrator()
        result = await orch.run_pipeline(["test_source"], ["test_target"], "test_pipeline")
        assert result["pipeline_id"] == "test_pipeline"
        assert result["agents_used"] == 7
