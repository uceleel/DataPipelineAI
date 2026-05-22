"""Integration tests for DataPipelineAI — testing agent coordination."""
import asyncio
import pytest
from src.agents.ingestion_agent import IngestionAgent, DataSource
from src.agents.transformation_agent import TransformationAgent, TransformationRule
from src.agents.quality_agent import QualityAgent, QualityRule
from src.agents.loading_agent import LoadingAgent, LoadTarget
from src.agents.scheduler_agent import SchedulerAgent, PipelineTask
from src.agents.monitor_agent import MonitorAgent
from src.agents.reporting_agent import ReportingAgent
from src.orchestrator import PipelineOrchestrator
from src.models.pipeline_state import PipelineStateManager, PipelineCheckpoint
from src.connectors.database_connector import DatabaseConnector, ConnectionConfig
from src.connectors.api_connector import APIConnector, APIConfig
from src.connectors.file_connector import FileConnector, FileConfig
from src.connectors.stream_connector import StreamConnector, StreamConfig
from src.utils.data_enrichment import DataEnricher
from src.utils.pipeline_analytics import PipelineAnalytics
from src.utils.metrics_collector import MetricsCollector
from src.utils.retry_handler import RetryHandler, RetryPolicy
from src.utils.schema_registry import SchemaRegistry, SchemaDefinition
from src.utils.data_serializers import DataSerializer
from src.utils.config_manager import ConfigManager, PipelineConfig


class TestIngestionTransformation:
    """Test ingestion followed by transformation."""
    def test_ingest_then_transform(self):
        ingestion = IngestionAgent()
        ingestion.register_source(DataSource(source_id="s1", source_type="api", connection_config={}))
        result = asyncio.run(ingestion.ingest("s1"))
        assert result.status == "success"
        transformation = TransformationAgent()
        transformation.add_rule(TransformationRule("r1", "clean", "name", operation="trim"))
        data = [{"name": "  test  "}]
        transformed, report = transformation.transform(data)
        assert transformed[0]["name"] == "test"


class TestTransformationQuality:
    """Test transformation followed by quality check."""
    def test_transform_then_validate(self):
        transformation = TransformationAgent()
        transformation.add_rule(TransformationRule("r1", "clean", "email", operation="lowercase"))
        data = [{"email": "TEST@EXAMPLE.COM", "name": "test"}]
        transformed, _ = transformation.transform(data)
        quality = QualityAgent()
        quality.add_rule(QualityRule("q1", "completeness", "email", "not_empty"))
        report = quality.validate(transformed)
        assert report.quality_score == 1.0


class TestFullPipeline:
    """Test full pipeline orchestration."""
    def test_orchestrator_init(self):
        orch = PipelineOrchestrator()
        status = orch.get_status()
        assert len(status["agents"]) == 7

    def test_orchestrator_health(self):
        orch = PipelineOrchestrator()
        health = orch.get_health_check()
        assert health["healthy"] == True

    @pytest.mark.asyncio
    async def test_run_pipeline(self):
        orch = PipelineOrchestrator()
        result = await orch.run_pipeline(["test_source"], ["test_target"])
        assert result["agents_used"] == 7


class TestSchedulerDependencyChain:
    """Test scheduler dependency resolution."""
    def test_three_stage_pipeline(self):
        scheduler = SchedulerAgent()
        scheduler.register_task(PipelineTask(task_id="ingest", task_type="ingestion"))
        scheduler.register_task(PipelineTask(task_id="transform", task_type="transformation", dependencies=["ingest"]))
        scheduler.register_task(PipelineTask(task_id="load", task_type="loading", dependencies=["transform"]))
        order = scheduler.get_execution_order()
        assert order == ["ingest", "transform", "load"]

    def test_parallel_tasks(self):
        scheduler = SchedulerAgent()
        scheduler.register_task(PipelineTask(task_id="a", task_type="ingestion"))
        scheduler.register_task(PipelineTask(task_id="b", task_type="ingestion"))
        scheduler.register_task(PipelineTask(task_id="c", task_type="loading", dependencies=["a", "b"]))
        ready = scheduler.get_ready_tasks()
        assert len(ready) == 2

    def test_failed_retry(self):
        scheduler = SchedulerAgent()
        scheduler.register_task(PipelineTask(task_id="t1", task_type="test", max_retries=3))
        scheduler.mark_failed("t1")
        assert scheduler.tasks["t1"].status == "pending"
        scheduler.mark_failed("t1")
        assert scheduler.tasks["t1"].status == "pending"
        scheduler.mark_failed("t1")
        assert scheduler.tasks["t1"].status == "failed"


class TestMonitoringPipeline:
    """Test monitoring integration with pipeline metrics."""
    def test_end_to_end_monitoring(self):
        monitor = MonitorAgent()
        monitor.set_sla("pipeline.duration", 30.0, "lt")
        monitor.set_sla("quality.score", 0.9, "gt")
        monitor.record_metric("pipeline.duration", 25.0, "seconds")
        monitor.record_metric("quality.score", 0.95)
        violations = monitor.check_slas()
        assert len(violations) == 0

    def test_sla_violation_alerts(self):
        monitor = MonitorAgent()
        monitor.set_sla("pipeline.duration", 10.0, "lt")
        monitor.record_metric("pipeline.duration", 50.0, "seconds")
        assert monitor.violations_detected == 1


class TestStateManagement:
    """Test pipeline state and checkpointing."""
    def test_checkpoint_roundtrip(self):
        checkpoint = PipelineCheckpoint(
            checkpoint_id="cp1", pipeline_id="p1", stage="transformation",
            records_processed=1000, last_record_id="rec-1000",
        )
        serialized = checkpoint.serialize()
        restored = PipelineCheckpoint.deserialize(serialized)
        assert restored.pipeline_id == "p1"
        assert restored.records_processed == 1000

    def test_state_manager_lifecycle(self):
        mgr = PipelineStateManager()
        mgr.start_pipeline("p1")
        mgr.update_stage("p1", "ingestion")
        mgr.save_checkpoint(PipelineCheckpoint("cp1", "p1", "ingestion", 500, "r500"))
        mgr.complete_pipeline("p1", "success")
        info = mgr.get_pipeline_info("p1")
        assert info["status"] == "success"

    def test_get_latest_checkpoint(self):
        mgr = PipelineStateManager()
        mgr.save_checkpoint(PipelineCheckpoint("cp1", "p1", "ingestion", 100, "r100"))
        mgr.save_checkpoint(PipelineCheckpoint("cp2", "p1", "transformation", 200, "r200"))
        latest = mgr.get_latest_checkpoint("p1")
        assert latest.checkpoint_id == "cp2"

    def test_running_pipelines(self):
        mgr = PipelineStateManager()
        mgr.start_pipeline("p1")
        mgr.start_pipeline("p2")
        running = mgr.get_running_pipelines()
        assert len(running) == 2
        mgr.complete_pipeline("p1")
        running = mgr.get_running_pipelines()
        assert len(running) == 1


class TestConnectorIntegration:
    """Test connector interactions."""
    def test_database_connector_lifecycle(self):
        conn = DatabaseConnector(ConnectionConfig(db_type="postgres"))
        assert conn.connected == False
        asyncio.run(conn.connect())
        assert conn.connected == True
        asyncio.run(conn.disconnect())
        assert conn.connected == False

    def test_api_connector_auth(self):
        conn = APIConnector(APIConfig(base_url="https://api.example.com", auth_type="bearer", bearer_token="tok"))
        headers = conn._get_auth_headers()
        assert "Authorization" in headers

    def test_file_connector_format_detection(self):
        conn = FileConnector()
        assert conn.detect_file_type("data.json") == "json"
        assert conn.detect_file_type("data.csv") == "csv"
        assert conn.detect_file_type("data.jsonl") == "jsonl"
        assert conn.detect_file_type("data.tsv") == "tsv"

    def test_stream_connector_buffer(self):
        from src.connectors.stream_connector import StreamMessage
        conn = StreamConnector(StreamConfig(stream_type="kafka", batch_size=3))
        for i in range(2):
            msg = StreamMessage(topic="t", partition=0, offset=i, key=str(i), value=str(i), timestamp=0)
            full = conn.buffer_message(msg)
            assert full == False
        msg = StreamMessage(topic="t", partition=0, offset=2, key="2", value="2", timestamp=0)
        full = conn.buffer_message(msg)
        assert full == True


class TestEnrichmentIntegration:
    """Test data enrichment in pipeline context."""
    def test_enrichment_chain(self):
        enricher = DataEnricher()
        record = {"name": "John Doe", "email": "john@example.com", "created_at": 1700000000}
        record = enricher.enrich_hash(record, ["name", "email"])
        record = enricher.enrich_timestamp(record, "created_at")
        assert "record_hash" in record
        assert "created_at_parsed" in record

    def test_enrichment_with_reference(self):
        enricher = DataEnricher()
        enricher.load_reference_data("users", {"1": {"name": "Alice", "role": "admin"}})
        record = {"user_id": "1", "action": "login"}
        result = enricher.enrich_lookup(record, "user_id", "users")
        assert "ref_name" in result
        assert result["ref_name"] == "Alice"
