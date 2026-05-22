"""
TransformationAgent — Data transformation and enrichment pipeline.
Handles data cleaning, normalization, deduplication, schema mapping,
and feature engineering with configurable transformation rules.
"""
import logging
import re
import hashlib
import time
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class TransformationRule:
    rule_id: str
    rule_type: str  # "clean", "normalize", "map", "enrich", "deduplicate", "filter"
    source_field: str
    target_field: str = ""
    operation: str = ""
    parameters: dict[str, Any] = field(default_factory=dict)
    enabled: bool = True


@dataclass
class TransformationResult:
    records_input: int
    records_output: int
    rules_applied: int
    records_dropped: int
    records_enriched: int
    duration_seconds: float
    errors: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {"input": self.records_input, "output": self.records_output,
                "rules_applied": self.rules_applied, "dropped": self.records_dropped}


class TransformationAgent:
    """Applies configurable transformation rules to data records."""

    BUILT_IN_TRANSFORMS = {
        "trim": lambda v, _: str(v).strip() if isinstance(v, str) else v,
        "lowercase": lambda v, _: str(v).lower() if isinstance(v, str) else v,
        "uppercase": lambda v, _: str(v).upper() if isinstance(v, str) else v,
        "to_int": lambda v, _: int(float(v)) if v else 0,
        "to_float": lambda v, _: float(v) if v else 0.0,
        "null_to_default": lambda v, p: v if v is not None else p.get("default", ""),
        "regex_extract": lambda v, p: re.search(p.get("pattern", ""), str(v)).group(0) if v and re.search(p.get("pattern", ""), str(v)) else "",
        "hash_sha256": lambda v, _: hashlib.sha256(str(v).encode()).hexdigest()[:16] if v else "",
        "round": lambda v, p: round(float(v), p.get("decimals", 2)) if v else 0.0,
        "strip_html": lambda v, _: re.sub(r"<[^>]+>", "", str(v)) if v else "",
        "truncate": lambda v, p: str(v)[:p.get("max_length", 100)] if v else "",
    }

    def __init__(self, config: dict[str, Any] | None = None):
        self.config = config or {}
        self.transformations_applied = 0
        self.records_processed = 0
        self.rules: list[TransformationRule] = []
        logger.info("TransformationAgent initialized")

    def add_rule(self, rule: TransformationRule):
        """Add a transformation rule to the pipeline."""
        self.rules.append(rule)

    def clear_rules(self):
        self.rules.clear()

    def transform(self, records: list[dict[str, Any]],
                   rules: list[TransformationRule] | None = None) -> tuple[list[dict], TransformationResult]:
        """Apply transformation rules to a batch of records."""
        start = time.time()
        active_rules = rules or self.rules
        input_count = len(records)
        output_records = []
        dropped = 0
        enriched = 0
        for record in records:
            transformed = dict(record)
            for rule in active_rules:
                if not rule.enabled:
                    continue
                try:
                    prev_len = len(transformed)
                    transformed = self._apply_rule(transformed, rule)
                    self.transformations_applied += 1
                    if len(transformed) > prev_len:
                        enriched += 1
                except Exception as e:
                    logger.warning("Rule %s failed: %s", rule.rule_id, e)
            if self._should_keep(transformed, active_rules):
                output_records.append(transformed)
            else:
                dropped += 1
        self.records_processed += len(output_records)
        result = TransformationResult(
            records_input=input_count, records_output=len(output_records),
            rules_applied=self.transformations_applied, records_dropped=dropped,
            records_enriched=enriched, duration_seconds=round(time.time() - start, 3),
        )
        return output_records, result

    def _apply_rule(self, record: dict, rule: TransformationRule) -> dict:
        if rule.rule_type == "clean":
            return self._apply_clean(record, rule)
        elif rule.rule_type == "normalize":
            return self._apply_normalize(record, rule)
        elif rule.rule_type == "map":
            return self._apply_mapping(record, rule)
        elif rule.rule_type == "enrich":
            return self._apply_enrichment(record, rule)
        return record

    def _apply_clean(self, record: dict, rule: TransformationRule) -> dict:
        field_name = rule.source_field
        if field_name in record:
            transform = self.BUILT_IN_TRANSFORMS.get(rule.operation)
            if transform:
                record[field_name] = transform(record[field_name], rule.parameters)
        return record

    def _apply_normalize(self, record: dict, rule: TransformationRule) -> dict:
        field_name = rule.source_field
        if field_name in record and isinstance(record[field_name], str):
            record[field_name] = record[field_name].strip().lower()
        return record

    def _apply_mapping(self, record: dict, rule: TransformationRule) -> dict:
        source, target = rule.source_field, rule.target_field or rule.source_field
        if source in record:
            record[target] = record.pop(source)
        return record

    def _apply_enrichment(self, record: dict, rule: TransformationRule) -> dict:
        if rule.source_field in record and rule.target_field:
            record[rule.target_field] = record[rule.source_field]
        return record

    def _should_keep(self, record: dict, rules: list[TransformationRule]) -> bool:
        for rule in rules:
            if rule.rule_type != "filter":
                continue
            value = record.get(rule.source_field)
            if rule.operation == "not_null" and value is None:
                return False
            if rule.operation == "not_empty" and (value is None or value == ""):
                return False
            if rule.operation == "gt":
                try:
                    if float(value) <= rule.parameters.get("threshold", 0):
                        return False
                except (TypeError, ValueError):
                    return False
        return True

    def deduplicate(self, records: list[dict], key_fields: list[str]) -> list[dict]:
        """Remove duplicate records based on key fields."""
        seen = set()
        unique = []
        for record in records:
            key = tuple(str(record.get(f, "")) for f in key_fields)
            key_hash = hashlib.md5(str(key).encode()).hexdigest()
            if key_hash not in seen:
                seen.add(key_hash)
                unique.append(record)
        return unique

    def get_stats(self) -> dict[str, Any]:
        return {"transformations_applied": self.transformations_applied,
                "records_processed": self.records_processed,
                "rules_loaded": len(self.rules)}
