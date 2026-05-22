"""Tests for StreamConnector."""
import asyncio
import pytest
from src.connectors.stream_connector import StreamConnector, StreamConfig, StreamMessage, ConsumerStats


class TestStreamConnector:
    def test_init(self):
        conn = StreamConnector()
        assert conn.connected == False
        assert conn.stats.messages_consumed == 0

    def test_connect_valid(self):
        conn = StreamConnector(StreamConfig(stream_type="kafka", brokers=["localhost:9092"], topic="test"))
        result = asyncio.run(conn.connect())
        assert result == True
        assert conn.connected == True

    def test_connect_invalid(self):
        conn = StreamConnector(StreamConfig(stream_type="invalid"))
        result = asyncio.run(conn.connect())
        assert result == False

    def test_disconnect(self):
        conn = StreamConnector()
        asyncio.run(conn.connect())
        asyncio.run(conn.disconnect())
        assert conn.connected == False

    def test_poll_disconnected(self):
        conn = StreamConnector()
        messages = asyncio.run(conn.poll())
        assert messages == []

    def test_buffer_message(self):
        conn = StreamConnector(StreamConfig(stream_type="kafka", batch_size=2))
        msg = StreamMessage(topic="test", partition=0, offset=0, key="k", value="v", timestamp=0)
        full = conn.buffer_message(msg)
        assert full == False
        assert len(conn.message_buffer) == 1
        full = conn.buffer_message(msg)
        assert full == True

    def test_flush_buffer(self):
        conn = StreamConnector()
        msg = StreamMessage(topic="test", partition=0, offset=0, key="k", value="v", timestamp=0)
        conn.buffer_message(msg)
        flushed = conn.flush_buffer()
        assert len(flushed) == 1
        assert len(conn.message_buffer) == 0

    def test_seek(self):
        conn = StreamConnector()
        asyncio.run(conn.seek(0, 100))
        assert conn.committed_offsets[0] == 100

    def test_stats(self):
        conn = StreamConnector()
        stats = conn.get_stats()
        assert "connected" in stats
        assert "messages_consumed" in stats
        assert "buffer_size" in stats


class TestStreamMessage:
    def test_to_dict(self):
        msg = StreamMessage(topic="t", partition=0, offset=5, key="k", value="v", timestamp=1.0)
        d = msg.to_dict()
        assert d["topic"] == "t"
        assert d["offset"] == 5


class TestConsumerStats:
    def test_to_dict(self):
        stats = ConsumerStats(messages_consumed=100, bytes_consumed=5000)
        d = stats.to_dict()
        assert d["messages"] == 100
        assert d["bytes"] == 5000
