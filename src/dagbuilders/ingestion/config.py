"""Configuration for an ingestion flow — validates what ingestion needs."""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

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
    # Absolute path to the flow's check.sql (resolved from the flow directory).
    check_sql_path: str | None = None

    def __post_init__(self) -> None:
        super().__post_init__()
        missing = [k for k in ("project", "dataset", "table", "source_bucket") if not getattr(self, k)]
        if missing:
            raise ValueError(
                "config error: " + ", ".join(f"'{k}'" for k in missing) + " required for an ingestion flow"
            )
        if self.enable_check:
            # The check query lives in the flow's own check.sql, which must exist.
            if not self.check_sql_path:
                raise ValueError(
                    "config error: enable_check is set but no flow directory was given to locate check.sql"
                )
            if not Path(self.check_sql_path).is_file():
                raise ValueError(f"config error: check.sql not found at '{self.check_sql_path}'")

    @classmethod
    def from_dict(cls, data: dict, base_dir=None) -> "IngestionConfig":
        """Build (and validate) an IngestionConfig from a raw config dict.

        ``base_dir`` is the flow directory (where ``flow.json`` lives); the quality
        check reads its SQL from ``<base_dir>/check.sql``.
        """
        ingestion = data.get("ingestion", {}) or {}
        check_sql_path = str(Path(base_dir) / "check.sql") if base_dir is not None else None
        return cls(
            name=data.get("name", ""),
            schedule=data.get("schedule"),
            timezone=data.get("timezone", "UTC"),
            tags=list(data.get("tags", [])),
            input_assets=list(data.get("input_assets", [])),
            project=ingestion.get("project", ""),
            dataset=ingestion.get("dataset", ""),
            table=ingestion.get("table", ""),
            source_bucket=ingestion.get("source_bucket", ""),
            source_objects=list(ingestion.get("source_objects", [])),
            source_format=ingestion.get("source_format", "CSV"),
            enable_check=bool(ingestion.get("enable_check", False)),
            check_sql_path=check_sql_path,
        )
