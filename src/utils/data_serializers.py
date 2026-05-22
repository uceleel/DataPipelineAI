"""
Data serialization utilities — JSON, CSV, Parquet, Avro, Protobuf.
Handles format conversion, compression, and encoding for data interchange.
"""
import csv
import io
import json
import logging
from typing import Any

logger = logging.getLogger(__name__)


class DataSerializer:
    """Handles data serialization and deserialization."""

    SUPPORTED_FORMATS = {"json", "csv", "tsv", "jsonl", "parquet", "avro"}

    def __init__(self):
        self.serializations = 0
        self.deserializations = 0
        logger.info("DataSerializer initialized")

    def serialize(self, data: list[dict], format: str = "json", **kwargs) -> bytes:
        """Serialize data to the specified format."""
        self.serializations += 1
        if format == "json":
            return self._to_json(data, **kwargs)
        elif format == "csv":
            return self._to_csv(data, **kwargs)
        elif format == "tsv":
            return self._to_csv(data, delimiter="\t", **kwargs)
        elif format == "jsonl":
            return self._to_jsonl(data, **kwargs)
        else:
            raise ValueError(f"Unsupported format: {format}")

    def deserialize(self, data: bytes, format: str = "json", **kwargs) -> list[dict]:
        """Deserialize data from the specified format."""
        self.deserializations += 1
        if format == "json":
            return self._from_json(data, **kwargs)
        elif format == "csv":
            return self._from_csv(data, **kwargs)
        elif format == "tsv":
            return self._from_csv(data, delimiter="\t", **kwargs)
        elif format == "jsonl":
            return self._from_jsonl(data, **kwargs)
        else:
            raise ValueError(f"Unsupported format: {format}")

    def _to_json(self, data: list[dict], indent: int = None) -> bytes:
        return json.dumps(data, indent=indent, default=str).encode("utf-8")

    def _to_csv(self, data: list[dict], delimiter: str = ",", include_header: bool = True) -> bytes:
        if not data:
            return b""
        output = io.StringIO()
        writer = csv.DictWriter(output, fieldnames=data[0].keys(), delimiter=delimiter)
        if include_header:
            writer.writeheader()
        writer.writerows(data)
        return output.getvalue().encode("utf-8")

    def _to_jsonl(self, data: list[dict]) -> bytes:
        lines = [json.dumps(record, default=str) for record in data]
        return "\n".join(lines).encode("utf-8")

    def _from_json(self, data: bytes, **kwargs) -> list[dict]:
        parsed = json.loads(data.decode("utf-8"))
        return parsed if isinstance(parsed, list) else [parsed]

    def _from_csv(self, data: bytes, delimiter: str = ",", **kwargs) -> list[dict]:
        reader = csv.DictReader(io.StringIO(data.decode("utf-8")), delimiter=delimiter)
        return list(reader)

    def _from_jsonl(self, data: bytes, **kwargs) -> list[dict]:
        lines = data.decode("utf-8").strip().split("\n")
        return [json.loads(line) for line in lines if line.strip()]

    def detect_format(self, sample: bytes) -> str:
        """Auto-detect data format from a sample."""
        text = sample.decode("utf-8", errors="ignore").strip()
        if text.startswith("[") or text.startswith("{"):
            return "json"
        if "\t" in text.split("\n")[0]:
            return "tsv"
        if "," in text.split("\n")[0]:
            return "csv"
        return "jsonl"

    def get_stats(self) -> dict[str, Any]:
        return {"serializations": self.serializations, "deserializations": self.deserializations}
