"""Configuration for a Dataform flow — validates what Dataform needs."""
from __future__ import annotations

from dataclasses import dataclass, field

from dagbuilders.config import DagConfig


@dataclass
class DataformConfig(DagConfig):
    project: str = ""
    region: str = ""
    repository: str = ""
    dataform_tag: str | None = None
    vars: dict = field(default_factory=dict)
    enable_validation: bool = False

    def __post_init__(self) -> None:
        super().__post_init__()
        missing = [k for k in ("project", "region", "repository") if not getattr(self, k)]
        if missing:
            raise ValueError(
                "config error: " + ", ".join(f"'{k}'" for k in missing) + " required for a Dataform flow"
            )

    @classmethod
    def from_dict(cls, data: dict) -> "DataformConfig":
        """Build (and validate) a DataformConfig from a raw config dict."""
        dataform = data.get("dataform", {}) or {}
        return cls(
            name=data.get("name", ""),
            schedule=data.get("schedule"),
            timezone=data.get("timezone", "UTC"),
            tags=list(data.get("tags", [])),
            input_assets=list(data.get("input_assets", [])),
            output_assets=list(data.get("output_assets", [])),
            project=dataform.get("project", ""),
            region=dataform.get("region", ""),
            repository=dataform.get("repository", ""),
            dataform_tag=dataform.get("tag"),
            vars=dict(dataform.get("vars", {})),
            enable_validation=bool(dataform.get("enable_validation", False)),
        )
