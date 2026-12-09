"""Configuration for an ingestion flow — validates what ingestion needs.

The ingestion contract: read globbed files from a ``bucket``, load them **raw into a
date-sharded staging table** derived from the target, then **transform** (INSERT INTO the
target), optionally followed by a **quality check**.

The target table is structured — ``project`` + ``dataset`` + ``table`` — and the builder
injects those as Jinja params, so the config is the single source of truth for the
destination; ``transform.sql`` doesn't hard-code it (it writes
``{{ params.project }}.{{ params.dataset }}.{{ params.table }}``). The raw staging table is
derived as ``<project>.<dataset>.<table>_raw`` (date-sharded); the builder also injects its
fully-resolved, wildcarded form as ``{{ params.raw }}``, so ``transform.sql`` doesn't
construct the ``_raw_*`` suffix itself either — only flow.json names the exact table.

The SQL lives in the flow's own files (``transform.sql``, and ``check.sql`` when the check
is enabled), read **once** here and held in memory.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from dagbuilders.config import DagConfig


@dataclass
class IngestionConfig(DagConfig):
    bucket: str = ""               # source GCS bucket
    glob: str = ""                 # a glob (wildcards) — GCS/BigQuery match it natively
    file_format: str = "CSV"
    project: str = ""              # BigQuery project of the target (and the raw staging)
    dataset: str = ""              # target dataset
    table: str = ""                # target table
    enable_check: bool = False
    # Read once from the flow folder, kept in memory — the builder opens no file at build time.
    transform_sql: str | None = None   # from transform.sql (required)
    check_sql: str | None = None       # from check.sql (required only when enable_check)

    @property
    def target(self) -> str:
        """Fully-qualified target table: ``project.dataset.table``."""
        return f"{self.project}.{self.dataset}.{self.table}"

    @property
    def raw(self) -> str:
        """Base of the date-sharded raw staging table: ``project.dataset.table_raw``.
        The load lands in ``<raw>_<YYYYMMDD>``; the transform reads ``<raw>_*``."""
        return f"{self.project}.{self.dataset}.{self.table}_raw"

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
            project=ingestion.get("project", ""),
            dataset=ingestion.get("dataset", ""),
            table=ingestion.get("table", ""),
            enable_check=enable_check,
            transform_sql=transform_sql,
            check_sql=check_sql,
        )
