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
  builder doesn't pick it apart, and **nothing about its shape is validated here**: it's the
  flow's SQL and the flow's problem if it's wrong. ``transform.sql`` writes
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
    """Ingestion config fields (see the module docstring for the ``target`` vs ``sql_params``
    split). ``glob`` is a glob, not a regex — GCS/BigQuery match it natively. ``transform_sql``
    is required; ``check_sql`` only when ``enable_check``; both are read once from the flow
    folder and held in memory, so the builder opens no file at build time."""

    bucket: str = ""
    glob: str = ""
    file_format: str = "CSV"
    target: dict = field(default_factory=dict)
    sql_params: dict = field(default_factory=dict)
    enable_check: bool = False
    transform_sql: str | None = None
    check_sql: str | None = None

    def _errors(self) -> list[str]:
        """Collect ingestion's own validation errors on top of the base ones. ``sql_params``
        is deliberately not validated — it is injected into the SQL as-is, so whatever the
        flow gets wrong there is the flow's problem, not the config's."""
        errors = super()._errors()
        missing = [k for k in ("bucket", "glob") if not getattr(self, k)]
        if missing:
            errors.append(
                "config error: " + ", ".join(f"'{k}'" for k in missing) + " required for an ingestion flow"
            )
        if not all(self.target.get(f) for f in ("project", "dataset", "table")):
            errors.append("config error: 'target' needs 'project', 'dataset' and 'table'")
        if not self.transform_sql:
            errors.append(
                "config error: transform.sql content is missing "
                "(build the config with from_dict(..., base_dir=<flow dir>))"
            )
        if self.enable_check and not self.check_sql:
            errors.append("config error: enable_check is set but check.sql content is missing")
        return errors

    @classmethod
    def from_dict(cls, data: dict, base_dir=None) -> "IngestionConfig":
        """Build (and validate) an IngestionConfig from a raw config dict.

        ``base_dir`` is the flow directory (where ``flow.json`` lives). The SQL files are
        read **once, here**: ``transform.sql`` (always) and ``check.sql`` (when the check
        is enabled); their content is stored on the config and nothing reads them again.
        """
        ingestion = data.get("ingestion", {}) or {}
        enable_check = bool(ingestion.get("enable_check", False))

        def read_sql(filename: str) -> str | None:
            """Return the file's content, or None when it (or ``base_dir``) is missing. The
            missing-content error is raised with every other error by ``_errors``, so SQL
            presence is validated like any other field instead of blowing up fail-fast here."""
            if base_dir is None:
                return None
            path = Path(base_dir) / filename
            return path.read_text(encoding="utf-8") if path.is_file() else None

        transform_sql = read_sql("transform.sql")
        check_sql = read_sql("check.sql") if enable_check else None

        return cls(
            **cls._base_fields(data),
            bucket=ingestion.get("bucket", ""),
            glob=ingestion.get("glob", ""),
            file_format=ingestion.get("file_format", "CSV"),
            target=dict(ingestion.get("target", {}) or {}),
            sql_params=dict(ingestion.get("sql_params", {}) or {}),
            enable_check=enable_check,
            transform_sql=transform_sql,
            check_sql=check_sql,
        )
