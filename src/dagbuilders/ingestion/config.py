"""Configuration for an ingestion flow — validates what ingestion needs."""
from __future__ import annotations

from dataclasses import dataclass, field

from dagbuilders.config import DagConfig


@dataclass
class IngestionConfig(DagConfig):
    project: str = ""
    dataset: str = ""
    table: str = ""
    source_bucket: str = ""
    source_objects: list[str] = field(default_factory=list)
    source_format: str = "CSV"
    enable_check: bool = False

    def __post_init__(self) -> None:
        super().__post_init__()
        missing = [k for k in ("project", "dataset", "table", "source_bucket") if not getattr(self, k)]
        if missing:
            raise ValueError(
                "config error: " + ", ".join(f"'{k}'" for k in missing) + " required for an ingestion flow"
            )

    @classmethod
    def from_dict(cls, data: dict) -> "IngestionConfig":
        """Build (and validate) an IngestionConfig from a raw config dict."""
        ingestion = data.get("ingestion", {}) or {}
        return cls(
            name=data.get("name", ""),
            schedule=data.get("schedule"),
            timezone=data.get("timezone", "UTC"),
            tags=list(data.get("tags", [])),
            input_assets=list(data.get("input_assets", [])),
            output_assets=list(data.get("output_assets", [])),
            project=ingestion.get("project", ""),
            dataset=ingestion.get("dataset", ""),
            table=ingestion.get("table", ""),
            source_bucket=ingestion.get("source_bucket", ""),
            source_objects=list(ingestion.get("source_objects", [])),
            source_format=ingestion.get("source_format", "CSV"),
            enable_check=bool(ingestion.get("enable_check", False)),
        )
