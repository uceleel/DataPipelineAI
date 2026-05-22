"""Tests for connector modules."""
import asyncio
import pytest
from src.connectors.database_connector import DatabaseConnector, ConnectionConfig, QueryResult
from src.connectors.api_connector import APIConnector, APIConfig, APIResponse
from src.connectors.file_connector import FileConnector, FileConfig, FileReadResult


class TestDatabaseConnector:
    def test_init(self):
        conn = DatabaseConnector()
        assert conn.connected == False
    def test_connect(self):
        conn = DatabaseConnector(ConnectionConfig(db_type="postgres", host="localhost"))
        result = asyncio.run(conn.connect())
        assert result == True
        assert conn.connected == True
    def test_disconnect(self):
        conn = DatabaseConnector()
        asyncio.run(conn.connect())
        asyncio.run(conn.disconnect())
        assert conn.connected == False
    def test_stats(self):
        conn = DatabaseConnector()
        stats = conn.get_stats()
        assert "connected" in stats
        assert "queries_executed" in stats


class TestAPIConnector:
    def test_init(self):
        conn = APIConnector()
        assert conn.requests_made == 0
    def test_auth_headers_none(self):
        conn = APIConnector(APIConfig(base_url="https://api.example.com"))
        headers = conn._get_auth_headers()
        assert "Authorization" not in headers
    def test_auth_headers_bearer(self):
        conn = APIConnector(APIConfig(base_url="https://api.example.com", auth_type="bearer", bearer_token="tok123"))
        headers = conn._get_auth_headers()
        assert headers["Authorization"] == "Bearer tok123"
    def test_cache(self):
        conn = APIConnector()
        conn.cache["test"] = APIResponse(status_code=200, data={}, headers={}, duration_seconds=0.1)
        assert len(conn.cache) == 1
        conn.clear_cache()
        assert len(conn.cache) == 0
    def test_stats(self):
        conn = APIConnector()
        stats = conn.get_stats()
        assert "requests_made" in stats


class TestFileConnector:
    def test_init(self):
        conn = FileConnector()
        assert conn.files_read == 0
    def test_detect_type(self):
        conn = FileConnector()
        assert conn.detect_file_type("data.json") == "json"
        assert conn.detect_file_type("data.csv") == "csv"
        assert conn.detect_file_type("data.jsonl") == "jsonl"
    def test_read_nonexistent(self):
        conn = FileConnector()
        result = asyncio.run(conn.read_file(FileConfig(path="/nonexistent.json")))
        assert result.total_rows == 0
    def test_stats(self):
        conn = FileConnector()
        stats = conn.get_stats()
        assert "files_read" in stats
        assert "total_records_read" in stats
