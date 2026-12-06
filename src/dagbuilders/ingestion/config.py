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
    # The check query's **content**, read once (from the flow's check.sql) and held in
    # memory. The builder never touches the filesystem, so building the DAG — including
    # the single-task parse on a worker — depends on no external file.
    check_sql: str | None = None

    def __post_init__(self) -> None:
        super().__post_init__()
        missing = [k for k in ("project", "dataset", "table", "source_bucket") if not getattr(self, k)]
        if missing:
            raise ValueError(
                "config error: " + ", ".join(f"'{k}'" for k in missing) + " required for an ingestion flow"
            )
        if self.enable_check and not self.check_sql:
            raise ValueError(
                "config error: enable_check is set but check.sql content is missing "
                "(build the config with from_dict(..., base_dir=<flow dir>))"
            )

    @classmethod
    def from_dict(cls, data: dict, base_dir=None) -> "IngestionConfig":
        """Build (and validate) an IngestionConfig from a raw config dict.

        ``base_dir`` is the flow directory (where ``flow.json`` lives). When the quality
        check is enabled, the SQL is read **once, here** from ``<base_dir>/check.sql`` and
        its content is stored on the config; nothing reads the file again afterwards.
        """
        ingestion = data.get("ingestion", {}) or {}
        resources = data.get("resources", {}) or {}
        enable_check = bool(ingestion.get("enable_check", False))

        check_sql = None
        if enable_check:
            if base_dir is None:
                raise ValueError(
                    "config error: enable_check is set but no flow directory was given to read check.sql"
                )
            sql_file = Path(base_dir) / "check.sql"
            if not sql_file.is_file():
                raise ValueError(f"config error: check.sql not found at '{sql_file}'")
            check_sql = sql_file.read_text()

        return cls(
            name=data.get("name", ""),
            schedule=data.get("schedule"),
            timezone=data.get("timezone", "UTC"),
            tags=list(data.get("tags", [])),
            input_assets=list(data.get("input_assets", [])),
            pool=resources.get("pool"),
            priority_weight=resources.get("priority_weight"),
            weight_rule=resources.get("weight_rule"),
            queue=resources.get("queue"),
            max_active_tasks=resources.get("max_active_tasks"),
            max_active_runs=resources.get("max_active_runs"),
            project=ingestion.get("project", ""),
            dataset=ingestion.get("dataset", ""),
            table=ingestion.get("table", ""),
            source_bucket=ingestion.get("source_bucket", ""),
            source_objects=list(ingestion.get("source_objects", [])),
            source_format=ingestion.get("source_format", "CSV"),
            enable_check=enable_check,
            check_sql=check_sql,
        )
