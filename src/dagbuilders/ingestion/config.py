"""Configuration for an ingestion flow — validates what ingestion needs.

The ingestion contract: read globbed files from a ``bucket``, load them **raw**, then
**transform** (INSERT INTO the target), optionally followed by a **quality check**.

The target table is structured — ``target: {project, dataset, table}`` in flow.json — and
the builder injects those three as Jinja params, so ``transform.sql`` never hard-codes the
destination (it writes ``{{ params.project }}.{{ params.dataset }}.{{ params.table }}``).

There is **no automatic raw-staging table anymore**: the platform doesn't derive or guess
it. The developer names it themselves in flow.json's free-form ``params`` dict (e.g.
``{"raw": "data-platform-prod.crm.customers_raw_*"}``) — whatever's in there is injected
as-is into the SQL's Jinja params (``{{ params.raw }}``), and ``load_raw``'s own destination
reads it back the same way. flow.json is the only place the exact name lives.

The SQL lives in the flow's own files (``transform.sql``, and ``check.sql`` when the check
is enabled), read **once** here and held in memory.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

from dagbuilders.config import DagConfig


@dataclass
class IngestionConfig(DagConfig):
    bucket: str = ""               # source GCS bucket
    glob: str = ""                 # a glob (wildcards) — GCS/BigQuery match it natively
    file_format: str = "CSV"
    project: str = ""              # target.project
    dataset: str = ""              # target.dataset
    table: str = ""                # target.table
    # Free-form, developer-owned: whatever's here is injected as Jinja params into the SQL
    # (on top of project/dataset/table). This is where a flow names its own raw staging
    # table, e.g. {"raw": "data-platform-prod.crm.customers_raw_*"} — nothing is derived.
    params: dict = field(default_factory=dict)
    enable_check: bool = False
    # Read once from the flow folder, kept in memory — the builder opens no file at build time.
    transform_sql: str | None = None   # from transform.sql (required)
    check_sql: str | None = None       # from check.sql (required only when enable_check)

    @property
    def target(self) -> str:
        """Fully-qualified target table: ``project.dataset.table``."""
        return f"{self.project}.{self.dataset}.{self.table}"

    def __post_init__(self) -> None:
        super().__post_init__()
        missing = [
            k for k in ("bucket", "glob", "project", "dataset", "table")
            if not getattr(self, k)
        ]
        if missing:
            raise ValueError(
                "config error: " + ", ".join(f"'{k}'" for k in missing) + " required for an ingestion flow"
            )
        if not self.params.get("raw"):
            raise ValueError(
                "config error: 'params.raw' is required — the flow must name its own "
                "raw staging table, nothing is derived automatically"
            )
        if not self.transform_sql:
            raise ValueError(
                "config error: transform.sql content is missing "
                "(build the config with from_dict(..., base_dir=<flow dir>))"
            )
        if self.enable_check and not self.check_sql:
            raise ValueError("config error: enable_check is set but check.sql content is missing")

    @classmethod
    def from_dict(cls, data: dict, base_dir=None) -> "IngestionConfig":
        """Build (and validate) an IngestionConfig from a raw config dict.

        ``base_dir`` is the flow directory (where ``flow.json`` lives). The SQL files are
        read **once, here**: ``transform.sql`` (always) and ``check.sql`` (when the check
        is enabled); their content is stored on the config and nothing reads them again.
        """
        ingestion = data.get("ingestion", {}) or {}
        target = ingestion.get("target", {}) or {}
        enable_check = bool(ingestion.get("enable_check", False))

        def read_sql(filename: str) -> str:
            if base_dir is None:
                raise ValueError(f"config error: no flow directory given to read {filename}")
            path = Path(base_dir) / filename
            if not path.is_file():
                raise ValueError(f"config error: {filename} not found at '{path}'")
            return path.read_text()

        transform_sql = read_sql("transform.sql")
        check_sql = read_sql("check.sql") if enable_check else None

        return cls(
            **cls._base_fields(data),          # common fields + the resources block (base class)
            bucket=ingestion.get("bucket", ""),
            glob=ingestion.get("glob", ""),
            file_format=ingestion.get("file_format", "CSV"),
            project=target.get("project", ""),
            dataset=target.get("dataset", ""),
            table=target.get("table", ""),
            params=dict(ingestion.get("params", {}) or {}),
            enable_check=enable_check,
            transform_sql=transform_sql,
            check_sql=check_sql,
        )
