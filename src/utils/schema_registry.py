"""
Schema registry for data pipeline schemas.
Manages schema definitions, versioning, compatibility checks,
and schema evolution for data contracts.
"""
import hashlib
import json
import logging
import time
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class SchemaDefinition:
    schema_id: str
    version: int
    fields: dict[str, str]  # field_name -> type
    required_fields: list[str] = field(default_factory=list)
    created_at: float = field(default_factory=time.time)
    description: str = ""
    compatibility: str = "backward"  # "backward", "forward", "full", "none"

    def to_dict(self) -> dict[str, Any]:
        return {"schema_id": self.schema_id, "version": self.version,
                "fields": self.fields, "required": self.required_fields,
                "compatibility": self.compatibility}

    def fingerprint(self) -> str:
        content = json.dumps({"fields": self.fields, "required": self.required_fields}, sort_keys=True)
        return hashlib.sha256(content.encode()).hexdigest()[:16]


class SchemaRegistry:
    """Manages schema definitions and versioning."""

    def __init__(self):
        self.schemas: dict[str, list[SchemaDefinition]] = {}
        self.registrations = 0
        logger.info("SchemaRegistry initialized")

    def register_schema(self, schema: SchemaDefinition) -> bool:
        """Register a new schema or new version."""
        if schema.schema_id not in self.schemas:
            self.schemas[schema.schema_id] = []
        # Check compatibility
        existing = self.schemas[schema.schema_id]
        if existing:
            latest = existing[-1]
            if not self._check_compatibility(latest, schema):
                logger.error("Schema %s v%d incompatible with v%d", schema.schema_id, schema.version, latest.version)
                return False
        self.schemas[schema.schema_id].append(schema)
        self.registrations += 1
        logger.info("Registered schema %s v%d", schema.schema_id, schema.version)
        return True

    def get_latest(self, schema_id: str) -> SchemaDefinition | None:
        versions = self.schemas.get(schema_id, [])
        return versions[-1] if versions else None

    def get_version(self, schema_id: str, version: int) -> SchemaDefinition | None:
        for schema in self.schemas.get(schema_id, []):
            if schema.version == version:
                return schema
        return None

    def _check_compatibility(self, old: SchemaDefinition, new: SchemaDefinition) -> bool:
        if new.compatibility == "none":
            return True
        if new.compatibility == "backward":
            # New schema must have all old required fields
            return all(f in new.fields for f in old.required_fields)
        if new.compatibility == "forward":
            # Old schema must have all new required fields
            return all(f in old.fields for f in new.required_fields)
        if new.compatibility == "full":
            return (all(f in new.fields for f in old.required_fields) and
                    all(f in old.fields for f in new.required_fields))
        return True

    def validate_record(self, record: dict, schema_id: str) -> tuple[bool, list[str]]:
        """Validate a record against a schema."""
        schema = self.get_latest(schema_id)
        if not schema:
            return False, [f"Schema not found: {schema_id}"]
        errors = []
        for field_name in schema.required_fields:
            if field_name not in record or record[field_name] is None:
                errors.append(f"Missing required field: {field_name}")
        for field_name, value in record.items():
            if field_name in schema.fields and value is not None:
                expected_type = schema.fields[field_name]
                if expected_type == "string" and not isinstance(value, str):
                    errors.append(f"Field {field_name}: expected string, got {type(value).__name__}")
                elif expected_type == "integer" and not isinstance(value, int):
                    errors.append(f"Field {field_name}: expected integer, got {type(value).__name__}")
                elif expected_type == "float" and not isinstance(value, (int, float)):
                    errors.append(f"Field {field_name}: expected float, got {type(value).__name__}")
        return len(errors) == 0, errors

    def get_stats(self) -> dict[str, Any]:
        return {"schemas_registered": self.registrations, "unique_schemas": len(self.schemas)}
