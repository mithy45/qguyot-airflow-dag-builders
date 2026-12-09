"""Configuration for an ingestion flow — validates what ingestion needs.

The ingestion contract: read globbed files from a ``bucket``, load them **raw** into
``target`` (the ``GCSToBigQueryOperator`` destination), then **transform** (INSERT INTO the
SQL target, reading the SQL source), optionally followed by a **quality check**.

Two separate, same-shaped ``{project, dataset, table}`` blocks in flow.json, for two
separate concerns::

    "target": {"project": ..., "dataset": ..., "table": "customers_raw"},
    "sql_params": {
      "target":  {"project": ..., "dataset": ..., "table": "customers"},
      "source":  {"project": ..., "dataset": ..., "table": "customers_raw_*"}
    }

- ``target`` (top level) is the **operator's own destination**: where ``load_raw`` writes
  each run — the builder appends the run's date itself (``<table>_{{ ds_nodash }}``), so
  ``table`` here is the raw staging's *base* name, no wildcard.
- ``sql_params`` is kept **as a single dict** and injected into the SQL tasks verbatim — the
  builder doesn't pick it apart. ``transform.sql`` writes
  ``{{ params.target.project }}.{{ params.target.dataset }}.{{ params.target.table }}`` and
  reads ``{{ params.source.project }}.{{ params.source.dataset }}.{{ params.source.table }}``.
  Nothing is derived: ``source.table`` already carries the wildcard pattern
  (e.g. ``customers_raw_*``) exactly as the flow wants it read.

flow.json is the only place any of these exact names live.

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
    # load_raw's own destination: {"project": ..., "dataset": ..., "table": ...} — table is
    # the raw staging's base name (no wildcard); the builder appends "_{{ ds_nodash }}".
    target: dict = field(default_factory=dict)
    # Injected as-is into the SQL tasks' Jinja params: {"target": {...}, "source": {...}}.
    sql_params: dict = field(default_factory=dict)
    enable_check: bool = False
    # Read once from the flow folder, kept in memory — the builder opens no file at build time.
    transform_sql: str | None = None   # from transform.sql (required)
    check_sql: str | None = None       # from check.sql (required only when enable_check)

    def __post_init__(self) -> None:
        super().__post_init__()
        missing = [k for k in ("bucket", "glob") if not getattr(self, k)]
        if missing:
            raise ValueError(
                "config error: " + ", ".join(f"'{k}'" for k in missing) + " required for an ingestion flow"
            )
        if not all(self.target.get(f) for f in ("project", "dataset", "table")):
            raise ValueError("config error: 'target' needs 'project', 'dataset' and 'table'")
        for key in ("target", "source"):
            block = self.sql_params.get(key) or {}
            if not all(block.get(f) for f in ("project", "dataset", "table")):
                raise ValueError(
                    f"config error: 'sql_params.{key}' needs 'project', 'dataset' and 'table'"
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
            target=dict(ingestion.get("target", {}) or {}),
            sql_params=dict(ingestion.get("sql_params", {}) or {}),
            enable_check=enable_check,
            transform_sql=transform_sql,
            check_sql=check_sql,
        )
