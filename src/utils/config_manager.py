"""
Configuration manager for DataPipelineAI.
Loads, validates, and manages pipeline configurations from
YAML, JSON, or environment variables.
"""
import json
import logging
import os
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class PipelineConfig:
    pipeline_id: str
    sources: list[dict[str, Any]] = field(default_factory=list)
    targets: list[dict[str, Any]] = field(default_factory=list)
    transformations: list[dict[str, Any]] = field(default_factory=list)
    quality_rules: list[dict[str, Any]] = field(default_factory=list)
    schedule: str = ""
    max_retries: int = 3
    timeout_seconds: int = 3600
    batch_size: int = 1000
    log_level: str = "INFO"

    def to_dict(self) -> dict[str, Any]:
        return {"pipeline_id": self.pipeline_id, "sources": len(self.sources),
                "targets": len(self.targets), "schedule": self.schedule}


class ConfigManager:
    """Manages pipeline configurations."""

    def __init__(self, config_dir: str = "."):
        self.config_dir = config_dir
        self.configs: dict[str, PipelineConfig] = {}
        self.env_vars: dict[str, str] = {}
        self._load_env()
        logger.info("ConfigManager initialized")

    def _load_env(self):
        """Load environment variables with PIPELINE_ prefix."""
        for key, value in os.environ.items():
            if key.startswith("PIPELINE_"):
                self.env_vars[key] = value

    def load_from_json(self, filepath: str) -> PipelineConfig:
        """Load pipeline config from JSON file."""
        with open(filepath) as f:
            data = json.load(f)
        config = PipelineConfig(
            pipeline_id=data.get("pipeline_id", "default"),
            sources=data.get("sources", []),
            targets=data.get("targets", []),
            transformations=data.get("transformations", []),
            quality_rules=data.get("quality_rules", []),
            schedule=data.get("schedule", ""),
            max_retries=data.get("max_retries", 3),
            timeout_seconds=data.get("timeout_seconds", 3600),
            batch_size=data.get("batch_size", 1000),
            log_level=data.get("log_level", "INFO"),
        )
        self.configs[config.pipeline_id] = config
        return config

    def save_to_json(self, pipeline_id: str, filepath: str):
        """Save pipeline config to JSON file."""
        config = self.configs.get(pipeline_id)
        if config:
            with open(filepath, "w") as f:
                json.dump(config.to_dict(), f, indent=2)

    def validate_config(self, config: PipelineConfig) -> list[str]:
        """Validate a pipeline configuration."""
        errors = []
        if not config.pipeline_id:
            errors.append("Missing pipeline_id")
        if not config.sources:
            errors.append("No sources defined")
        if not config.targets:
            errors.append("No targets defined")
        if config.batch_size <= 0:
            errors.append("batch_size must be positive")
        if config.timeout_seconds <= 0:
            errors.append("timeout_seconds must be positive")
        return errors

    def get_config(self, pipeline_id: str) -> PipelineConfig | None:
        return self.configs.get(pipeline_id)

    def list_configs(self) -> list[str]:
        return list(self.configs.keys())

    def get_stats(self) -> dict[str, Any]:
        return {"configs_loaded": len(self.configs), "env_vars": len(self.env_vars)}
