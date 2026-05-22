"""Tests for IngestionAgent."""
import asyncio
import pytest
from src.agents.ingestion_agent import IngestionAgent, DataSource, IngestionResult


class TestIngestionAgent:
    def test_initialization(self):
        agent = IngestionAgent()
        assert agent.ingestions_completed == 0
        assert agent.total_records_ingested == 0

    def test_register_valid_source(self):
        agent = IngestionAgent()
        source = DataSource(source_id="api1", source_type="api", connection_config={"url": "https://example.com"})
        assert agent.register_source(source) == True
        assert "api1" in agent.registered_sources

    def test_register_invalid_source(self):
        agent = IngestionAgent()
        source = DataSource(source_id="bad", source_type="invalid_type", connection_config={})
        assert agent.register_source(source) == False

    def test_unregister_source(self):
        agent = IngestionAgent()
        agent.register_source(DataSource(source_id="s1", source_type="api", connection_config={}))
        assert agent.unregister_source("s1") == True
        assert "s1" not in agent.registered_sources

    def test_ingest_success(self):
        agent = IngestionAgent()
        agent.register_source(DataSource(source_id="s1", source_type="api", connection_config={}))
        result = asyncio.run(agent.ingest("s1"))
        assert result.status == "success"
        assert agent.ingestions_completed == 1

    def test_ingest_unknown_source(self):
        agent = IngestionAgent()
        result = asyncio.run(agent.ingest("nonexistent"))
        assert result.status == "error"

    def test_ingestion_stats(self):
        agent = IngestionAgent()
        stats = agent.get_stats()
        assert "ingestions_completed" in stats
        assert "total_records" in stats
        assert "sources_registered" in stats
