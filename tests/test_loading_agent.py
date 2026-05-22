"""Tests for LoadingAgent."""
import asyncio
import pytest
from src.agents.loading_agent import LoadingAgent, LoadTarget, LoadResult


class TestLoadingAgent:
    def test_initialization(self):
        agent = LoadingAgent()
        assert agent.loads_completed == 0

    def test_register_target(self):
        agent = LoadingAgent()
        target = LoadTarget(target_id="pg1", target_type="postgres")
        assert agent.register_target(target) == True

    def test_register_invalid_target(self):
        agent = LoadingAgent()
        target = LoadTarget(target_id="bad", target_type="invalid")
        assert agent.register_target(target) == False

    def test_load_success(self):
        agent = LoadingAgent()
        agent.register_target(LoadTarget(target_id="s3", target_type="s3", batch_size=10))
        result = asyncio.run(agent.load([{"v": i} for i in range(25)], "s3"))
        assert result.records_loaded == 25
        assert result.batches_written == 3

    def test_load_unknown_target(self):
        agent = LoadingAgent()
        result = asyncio.run(agent.load([{"v": 1}], "nonexistent"))
        assert result.status == "error"

    def test_stats(self):
        agent = LoadingAgent()
        stats = agent.get_stats()
        assert "loads_completed" in stats
        assert "total_records_loaded" in stats
        assert "targets_registered" in stats
