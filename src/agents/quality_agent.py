"""
QualityAgent — Data quality validation and scoring.
Checks schema compliance, completeness, consistency, accuracy,
and freshness of data with configurable quality rules.
"""
import logging
import re
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class QualityRule:
    rule_id: str
    rule_type: str  # "schema", "completeness", "consistency", "accuracy", "freshness"
    field_name: str
    check: str
    severity: str = "error"
    parameters: dict[str, Any] = field(default_factory=dict)


@dataclass
class QualityReport:
    total_records: int
    valid_records: int
    invalid_records: int
    quality_score: float
    checks_run: int
    checks_passed: int
    checks_failed: int
    issues: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {"total": self.total_records, "valid": self.valid_records,
                "invalid": self.invalid_records, "score": round(self.quality_score, 3),
                "checks_passed": self.checks_passed, "checks_failed": self.checks_failed}


class QualityAgent:
    """Validates data quality against configurable rules."""

    def __init__(self, config: dict[str, Any] | None = None):
        self.config = config or {}
        self.validations_performed = 0
        self.total_records_checked = 0
        self.rules: list[QualityRule] = []
        logger.info("QualityAgent initialized")

    def add_rule(self, rule: QualityRule):
        self.rules.append(rule)

    def validate(self, records: list[dict[str, Any]],
                  rules: list[QualityRule] | None = None) -> QualityReport:
        """Validate data quality for a batch of records."""
        self.validations_performed += 1
        active_rules = rules or self.rules
        issues = []
        checks_passed = 0
        checks_failed = 0
        invalid_records = set()
        for rule in active_rules:
            for i, record in enumerate(records):
                passed = self._check_rule(record, rule)
                if passed:
                    checks_passed += 1
                else:
                    checks_failed += 1
                    invalid_records.add(i)
                    issues.append({"record_index": i, "rule_id": rule.rule_id,
                                   "type": rule.rule_type, "field": rule.field_name,
                                   "severity": rule.severity, "value": record.get(rule.field_name)})
        total_checks = checks_passed + checks_failed
        quality_score = checks_passed / total_checks if total_checks > 0 else 1.0
        self.total_records_checked += len(records)
        return QualityReport(
            total_records=len(records), valid_records=len(records) - len(invalid_records),
            invalid_records=len(invalid_records), quality_score=quality_score,
            checks_run=total_checks, checks_passed=checks_passed,
            checks_failed=checks_failed, issues=issues[:100],
        )

    def _check_rule(self, record: dict, rule: QualityRule) -> bool:
        value = record.get(rule.field_name)
        check = rule.check
        if check == "not_null":
            return value is not None
        elif check == "not_empty":
            return value is not None and value != ""
        elif check == "type_string":
            return isinstance(value, str) if value is not None else True
        elif check == "type_number":
            return isinstance(value, (int, float)) if value is not None else True
        elif check == "min_value":
            try:
                return float(value) >= rule.parameters.get("min", 0)
            except (TypeError, ValueError):
                return False
        elif check == "max_value":
            try:
                return float(value) <= rule.parameters.get("max", float("inf"))
            except (TypeError, ValueError):
                return False
        elif check == "regex":
            return bool(re.match(rule.parameters.get("pattern", ".*"), str(value))) if value is not None else False
        elif check == "in_set":
            return value in rule.parameters.get("values", [])
        elif check == "min_length":
            return len(str(value)) >= rule.parameters.get("min", 0) if value else False
        elif check == "max_length":
            return len(str(value)) <= rule.parameters.get("max", 999999) if value else True
        return True

    def auto_detect_schema(self, records: list[dict]) -> dict[str, str]:
        """Auto-detect field types from sample data."""
        if not records:
            return {}
        schema = {}
        sample = records[:100]
        all_keys = set()
        for r in sample:
            all_keys.update(r.keys())
        for key in all_keys:
            values = [r.get(key) for r in sample if r.get(key) is not None]
            if not values:
                schema[key] = "unknown"
            elif all(isinstance(v, bool) for v in values):
                schema[key] = "boolean"
            elif all(isinstance(v, int) for v in values):
                schema[key] = "integer"
            elif all(isinstance(v, float) for v in values):
                schema[key] = "float"
            else:
                schema[key] = "string"
        return schema

    def get_stats(self) -> dict[str, Any]:
        return {"validations_performed": self.validations_performed,
                "total_records_checked": self.total_records_checked,
                "rules_loaded": len(self.rules)}
