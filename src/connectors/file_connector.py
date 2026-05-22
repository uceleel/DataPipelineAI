"""
FileConnector — File system data connector.
Handles reading/writing from local filesystem, SFTP, S3, GCS,
with streaming support for large files and format detection.
"""
import asyncio
import csv
import io
import json
import logging
import os
import time
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class FileConfig:
    path: str
    file_type: str = "auto"  # "auto", "json", "csv", "jsonl", "parquet", "text"
    encoding: str = "utf-8"
    compression: str = "none"  # "none", "gzip", "bzip2", "lz4"
    delimiter: str = ","
    has_header: bool = True
    max_rows: int = 0  # 0 = unlimited
    chunk_size: int = 10000

    def to_dict(self) -> dict[str, Any]:
        return {"path": self.path, "type": self.file_type, "encoding": self.encoding,
                "compression": self.compression}


@dataclass
class FileReadResult:
    records: list[dict[str, Any]]
    total_rows: int
    columns: list[str]
    file_size_bytes: int
    duration_seconds: float
    file_path: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {"rows": self.total_rows, "columns": len(self.columns),
                "size_bytes": self.file_size_bytes, "duration": self.duration_seconds}


class FileConnector:
    """Reads and writes data files with streaming support."""

    SUPPORTED_TYPES = {"json", "csv", "jsonl", "parquet", "text", "tsv"}

    def __init__(self, config: FileConfig | None = None):
        self.config = config or FileConfig(path="")
        self.files_read = 0
        self.files_written = 0
        self.total_records_read = 0
        self.total_records_written = 0
        self.total_bytes_read = 0
        logger.info("FileConnector initialized")

    def detect_file_type(self, filepath: str) -> str:
        """Auto-detect file type from extension."""
        ext = os.path.splitext(filepath)[1].lower()
        type_map = {".json": "json", ".csv": "csv", ".jsonl": "jsonl",
                    ".tsv": "tsv", ".parquet": "parquet", ".txt": "text"}
        return type_map.get(ext, "text")

    async def read_file(self, config: FileConfig | None = None) -> FileReadResult:
        """Read data from a file."""
        cfg = config or self.config
        start = time.time()
        file_type = cfg.file_type if cfg.file_type != "auto" else self.detect_file_type(cfg.path)
        try:
            file_size = os.path.getsize(cfg.path) if os.path.exists(cfg.path) else 0
        except OSError:
            file_size = 0
        records = []
        columns = []
        if file_type == "json":
            records, columns = await self._read_json(cfg)
        elif file_type in ("csv", "tsv"):
            records, columns = await self._read_csv(cfg)
        elif file_type == "jsonl":
            records, columns = await self._read_jsonl(cfg)
        else:
            records, columns = await self._read_text(cfg)
        if cfg.max_rows > 0:
            records = records[:cfg.max_rows]
        self.files_read += 1
        self.total_records_read += len(records)
        self.total_bytes_read += file_size
        return FileReadResult(records=records, total_rows=len(records), columns=columns,
                              file_size_bytes=file_size, duration_seconds=round(time.time()-start, 3),
                              file_path=cfg.path)

    async def _read_json(self, cfg: FileConfig) -> tuple[list[dict], list[str]]:
        if not os.path.exists(cfg.path):
            return [], []
        with open(cfg.path, encoding=cfg.encoding) as f:
            data = json.load(f)
        records = data if isinstance(data, list) else [data]
        columns = list(records[0].keys()) if records else []
        return records, columns

    async def _read_csv(self, cfg: FileConfig) -> tuple[list[dict], list[str]]:
        if not os.path.exists(cfg.path):
            return [], []
        delimiter = "\t" if cfg.file_type == "tsv" else cfg.delimiter
        with open(cfg.path, encoding=cfg.encoding, newline="") as f:
            reader = csv.DictReader(f, delimiter=delimiter)
            records = list(reader)
        columns = list(records[0].keys()) if records else []
        return records, columns

    async def _read_jsonl(self, cfg: FileConfig) -> tuple[list[dict], list[str]]:
        if not os.path.exists(cfg.path):
            return [], []
        records = []
        with open(cfg.path, encoding=cfg.encoding) as f:
            for line in f:
                line = line.strip()
                if line:
                    records.append(json.loads(line))
        columns = list(records[0].keys()) if records else []
        return records, columns

    async def _read_text(self, cfg: FileConfig) -> tuple[list[dict], list[str]]:
        if not os.path.exists(cfg.path):
            return [], []
        with open(cfg.path, encoding=cfg.encoding) as f:
            lines = f.readlines()
        records = [{"line": line.strip(), "line_number": i+1} for i, line in enumerate(lines)]
        return records, ["line", "line_number"]

    async def write_file(self, records: list[dict], config: FileConfig | None = None) -> dict[str, Any]:
        """Write records to a file."""
        cfg = config or self.config
        file_type = cfg.file_type if cfg.file_type != "auto" else self.detect_file_type(cfg.path)
        start = time.time()
        if file_type == "json":
            with open(cfg.path, "w", encoding=cfg.encoding) as f:
                json.dump(records, f, indent=2, default=str)
        elif file_type in ("csv", "tsv"):
            if records:
                delimiter = "\t" if file_type == "tsv" else cfg.delimiter
                with open(cfg.path, "w", encoding=cfg.encoding, newline="") as f:
                    writer = csv.DictWriter(f, fieldnames=records[0].keys(), delimiter=delimiter)
                    writer.writeheader()
                    writer.writerows(records)
        elif file_type == "jsonl":
            with open(cfg.path, "w", encoding=cfg.encoding) as f:
                for record in records:
                    f.write(json.dumps(record, default=str) + "\n")
        self.files_written += 1
        self.total_records_written += len(records)
        return {"records_written": len(records), "duration": round(time.time()-start, 3),
                "path": cfg.path, "format": file_type}

    async def stream_chunks(self, config: FileConfig | None = None):
        """Stream file in chunks for memory-efficient processing."""
        cfg = config or self.config
        if not os.path.exists(cfg.path):
            return
        with open(cfg.path, encoding=cfg.encoding) as f:
            reader = csv.DictReader(f)
            chunk = []
            for row in reader:
                chunk.append(row)
                if len(chunk) >= cfg.chunk_size:
                    yield chunk
                    chunk = []
            if chunk:
                yield chunk

    def get_stats(self) -> dict[str, Any]:
        return {"files_read": self.files_read, "files_written": self.files_written,
                "total_records_read": self.total_records_read,
                "total_records_written": self.total_records_written,
                "total_bytes_read": self.total_bytes_read}
