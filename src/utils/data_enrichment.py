"""
Data enrichment utilities — augment records with additional data.
Provides geo-IP lookup, timestamp parsing, field derivation,
hash computation, and reference data enrichment.
"""
import hashlib
import logging
import re
import time
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger(__name__)


class DataEnricher:
    """Enriches data records with derived and lookup data."""

    def __init__(self):
        self.enrichments_applied = 0
        self.reference_data: dict[str, dict] = {}
        self.geo_cache: dict[str, dict] = {}
        logger.info("DataEnricher initialized")

    def enrich_timestamp(self, record: dict, field_name: str, target_field: str = "") -> dict:
        """Parse timestamp field and add derived components."""
        target = target_field or f"{field_name}_parsed"
        value = record.get(field_name)
        if not value:
            return record
        try:
            if isinstance(value, (int, float)):
                dt = datetime.fromtimestamp(value, tz=timezone.utc)
            else:
                dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            record[target] = {
                "iso": dt.isoformat(),
                "unix": dt.timestamp(),
                "year": dt.year,
                "month": dt.month,
                "day": dt.day,
                "hour": dt.hour,
                "weekday": dt.strftime("%A"),
                "quarter": (dt.month - 1) // 3 + 1,
            }
            self.enrichments_applied += 1
        except (ValueError, TypeError, OSError) as e:
            logger.warning("Timestamp parse failed for %s: %s", field_name, e)
        return record

    def enrich_hash(self, record: dict, fields: list[str], target_field: str = "record_hash") -> dict:
        """Compute hash of specified fields for deduplication."""
        values = "|".join(str(record.get(f, "")) for f in fields)
        record[target_field] = hashlib.sha256(values.encode()).hexdigest()[:16]
        self.enrichments_applied += 1
        return record

    def enrich_derived_field(self, record: dict, target_field: str, expression: str) -> dict:
        """Add a derived field using a simple expression."""
        try:
            # Simple field reference: "{field1}_{field2}"
            result = expression
            for key, value in record.items():
                result = result.replace(f"{{{key}}}", str(value))
            record[target_field] = result
            self.enrichments_applied += 1
        except Exception as e:
            logger.warning("Derived field failed: %s", e)
        return record

    def enrich_lookup(self, record: dict, lookup_field: str, reference_key: str,
                       target_fields: list[str] | None = None) -> dict:
        """Enrich record from reference data using a lookup field."""
        lookup_value = record.get(lookup_field)
        if not lookup_value:
            return record
        ref_data = self.reference_data.get(reference_key, {})
        match = ref_data.get(str(lookup_value))
        if match:
            fields_to_copy = target_fields or list(match.keys())
            for field in fields_to_copy:
                if field in match:
                    record[f"ref_{field}"] = match[field]
            self.enrichments_applied += 1
        return record

    def enrich_geo_ip(self, record: str) -> dict:
        """Geo-IP enrichment for IP addresses."""
        if record in self.geo_cache:
            return self.geo_cache[record]
        result = {"country": "Unknown", "city": "Unknown", "lat": 0.0, "lon": 0.0}
        self.geo_cache[record] = result
        return result

    def load_reference_data(self, key: str, data: dict[str, dict]):
        """Load reference data for lookup enrichment."""
        self.reference_data[key] = data
        logger.info("Loaded %d reference entries for key '%s'", len(data), key)

    def enrich_batch(self, records: list[dict], enrichments: list[dict]) -> list[dict]:
        """Apply multiple enrichments to a batch of records."""
        enriched = []
        for record in records:
            r = dict(record)
            for enrichment in enrichments:
                etype = enrichment.get("type")
                if etype == "timestamp":
                    r = self.enrich_timestamp(r, enrichment["field"], enrichment.get("target", ""))
                elif etype == "hash":
                    r = self.enrich_hash(r, enrichment["fields"], enrichment.get("target", "record_hash"))
                elif etype == "derived":
                    r = self.enrich_derived_field(r, enrichment["target"], enrichment["expression"])
                elif etype == "lookup":
                    r = self.enrich_lookup(r, enrichment["lookup_field"], enrichment["reference_key"])
            enriched.append(r)
        return enriched

    def get_stats(self) -> dict[str, Any]:
        return {"enrichments_applied": self.enrichments_applied,
                "reference_keys": len(self.reference_data),
                "geo_cache_size": len(self.geo_cache)}
