"""
IngestionAgent — Multi-source data ingestion pipeline.
Handles data collection from APIs, databases, file systems,
message queues, and streaming sources with backpressure control.
"""
import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class DataSource:
    source_id: str
    source_type: str  # "api", "database", "file", "stream", "s3", "kafka"
    connection_config: dict[str, Any]
    format: str = "json"
    batch_size: int = 1000
    enabled: bool = True
    last_sync: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return {"source_id": self.source_id, "type": self.source_type,
                "format": self.format, "enabled": self.enabled}


@dataclass
class IngestionResult:
    source_id: str
    records_ingested: int
    bytes_processed: int
    duration_seconds: float
    errors: list[str] = field(default_factory=list)
    status: str = "success"

    def to_dict(self) -> dict[str, Any]:
        return {"source_id": self.source_id, "records": self.records_ingested,
                "bytes": self.bytes_processed, "duration": self.duration_seconds,
                "status": self.status, "errors": len(self.errors)}


class IngestionAgent:
    """Handles multi-source data ingestion with configurable pipelines."""

    SUPPORTED_SOURCES = {"api", "database", "file", "stream", "s3", "kafka", "sftp", "gcs"}
    MAX_RETRIES = 3
    RETRY_DELAY = 5.0

    def __init__(self, config: dict[str, Any] | None = None):
        self.config = config or {}
        self.ingestions_completed = 0
        self.total_records_ingested = 0
        self.total_bytes_processed = 0
        self.registered_sources: dict[str, DataSource] = {}
        self.ingestion_history: list[IngestionResult] = []
        logger.info("IngestionAgent initialized")

    def register_source(self, source: DataSource) -> bool:
        """Register a new data source for ingestion."""
        if source.source_type not in self.SUPPORTED_SOURCES:
            logger.error("Unsupported source type: %s", source.source_type)
            return False
        self.registered_sources[source.source_id] = source
        logger.info("Registered source: %s (%s)", source.source_id, source.source_type)
        return True

    def unregister_source(self, source_id: str) -> bool:
        if source_id in self.registered_sources:
            del self.registered_sources[source_id]
            return True
        return False

    async def ingest(self, source_id: str, params: dict[str, Any] | None = None) -> IngestionResult:
        """Ingest data from a registered source with retry logic."""
        source = self.registered_sources.get(source_id)
        if not source:
            return IngestionResult(source_id=source_id, records_ingested=0,
                                   bytes_processed=0, duration_seconds=0,
                                   errors=[f"Source not found: {source_id}"], status="error")
        if not source.enabled:
            return IngestionResult(source_id=source_id, records_ingested=0,
                                   bytes_processed=0, duration_seconds=0,
                                   status="skipped")
        start = time.time()
        result = IngestionResult(source_id=source_id, records_ingested=0,
                                 bytes_processed=0, duration_seconds=0)
        for attempt in range(self.MAX_RETRIES):
            try:
                data = await self._fetch_data(source, params)
                result.records_ingested = len(data) if isinstance(data, list) else 1
                result.bytes_processed = self._estimate_size(data)
                result.status = "success"
                break
            except Exception as e:
                result.errors.append(f"Attempt {attempt+1}: {str(e)}")
                if attempt < self.MAX_RETRIES - 1:
                    await asyncio.sleep(self.RETRY_DELAY)
                else:
                    result.status = "failed"
        result.duration_seconds = round(time.time() - start, 3)
        self.ingestions_completed += 1
        self.total_records_ingested += result.records_ingested
        self.total_bytes_processed += result.bytes_processed
        source.last_sync = time.time()
        self.ingestion_history.append(result)
        return result

    async def ingest_all(self) -> list[IngestionResult]:
        """Ingest from all registered sources concurrently."""
        tasks = [self.ingest(sid) for sid in self.registered_sources]
        return await asyncio.gather(*tasks)

    async def _fetch_data(self, source: DataSource, params: dict | None) -> Any:
        """Fetch data from source — override for real implementations."""
        await asyncio.sleep(0.05)
        if source.source_type == "api":
            return []
        elif source.source_type == "database":
            return []
        elif source.source_type == "file":
            return []
        return []

    def _estimate_size(self, data: Any) -> int:
        if isinstance(data, (list, dict)):
            return len(str(data))
        return len(str(data))

    def get_ingestion_stats(self) -> dict[str, Any]:
        success = sum(1 for r in self.ingestion_history if r.status == "success")
        failed = sum(1 for r in self.ingestion_history if r.status == "failed")
        return {"total_ingestions": self.ingestions_completed, "successful": success,
                "failed": failed, "total_records": self.total_records_ingested,
                "total_bytes": self.total_bytes_processed}

    def get_stats(self) -> dict[str, Any]:
        return {"ingestions_completed": self.ingestions_completed,
                "total_records": self.total_records_ingested,
                "sources_registered": len(self.registered_sources)}
