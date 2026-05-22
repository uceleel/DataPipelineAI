"""Tests for SchedulerAgent."""
import pytest
from src.agents.scheduler_agent import SchedulerAgent, PipelineTask


class TestSchedulerAgent:
    def test_initialization(self):
        agent = SchedulerAgent()
        assert agent.tasks_registered == 0

    def test_register_task(self):
        agent = SchedulerAgent()
        agent.register_task(PipelineTask(task_id="t1", task_type="ingest"))
        assert agent.tasks_registered == 1

    def test_get_ready_tasks(self):
        agent = SchedulerAgent()
        agent.register_task(PipelineTask(task_id="t1", task_type="ingest"))
        ready = agent.get_ready_tasks()
        assert len(ready) == 1

    def test_dependencies(self):
        agent = SchedulerAgent()
        agent.register_task(PipelineTask(task_id="t1", task_type="ingest"))
        agent.register_task(PipelineTask(task_id="t2", task_type="transform", dependencies=["t1"]))
        ready = agent.get_ready_tasks()
        assert len(ready) == 1
        assert ready[0].task_id == "t1"

    def test_mark_completed(self):
        agent = SchedulerAgent()
        agent.register_task(PipelineTask(task_id="t1", task_type="ingest"))
        agent.mark_completed("t1")
        assert agent.tasks_executed == 1

    def test_execution_order(self):
        agent = SchedulerAgent()
        agent.register_task(PipelineTask(task_id="t1", task_type="ingest"))
        agent.register_task(PipelineTask(task_id="t2", task_type="transform", dependencies=["t1"]))
        agent.register_task(PipelineTask(task_id="t3", task_type="load", dependencies=["t2"]))
        order = agent.get_execution_order()
        assert order.index("t1") < order.index("t2") < order.index("t3")

    def test_stats(self):
        agent = SchedulerAgent()
        stats = agent.get_stats()
        assert "tasks_registered" in stats
        assert "tasks_executed" in stats
