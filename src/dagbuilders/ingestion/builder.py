"""The ingestion flow builder.

Tasks and dependencies are **conditional on the config** — enabling the quality
check adds a ``check`` task after ``load``, and the edges change with it. This class
only declares edges between its own tasks; the mother links ``start`` and ``end``
automatically.

The flow is a plain *extract → load → check*: pull from the source and stage it in
GCS, load the staged files into BigQuery, then (optionally) assert the result. The
**terminal task** declares the flow's output Assets as ``outlets`` — so a downstream,
data-aware flow only fires once the data is loaded *and* validated. One task = one
operator.
"""
from __future__ import annotations

from airflow.sdk import Asset
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryCheckOperator

from dagbuilders.builder import DagBuilder
from dagbuilders.ingestion.config import IngestionConfig


def _extract_to_staging(**_):
    """Placeholder extract step: pull from the source system and stage files in GCS."""
    return True


class IngestionBuilder(DagBuilder):
    kind = "ingestion"

    def __init__(self, config: IngestionConfig):
        super().__init__(config)

    @property
    def task_ids(self) -> list[str]:
        ids = ["extract", "load"]
        if self.config.enable_check:
            ids.append("check")
        return ids

    def make_task(self, task_id: str):
        if task_id == "extract":
            return self.make_extract_task()
        if task_id == "load":
            return self.make_load_task()
        if task_id == "check":
            return self.make_check_task()
        raise ValueError(f"Unknown task: {task_id}")

    def get_dependencies(self) -> list[tuple[str, str]]:
        # Only edges between this kind's own tasks — the mother links start/end.
        if self.config.enable_check:
            return [("extract", "load"), ("load", "check")]
        return [("extract", "load")]

    # --- per-task operators ------------------------------------------------
    def make_extract_task(self):
        return PythonOperator(task_id="extract", python_callable=_extract_to_staging)

    def make_load_task(self):
        cfg = self.config
        # The output Assets are emitted by the terminal task: if a check follows, the
        # check task announces the data instead, so downstream fires only once validated.
        emits = not cfg.enable_check
        return GCSToBigQueryOperator(
            task_id="load",
            bucket=cfg.source_bucket,
            source_objects=cfg.source_objects,
            destination_project_dataset_table=f"{cfg.project}.{cfg.dataset}.{cfg.table}",
            source_format=cfg.source_format,
            write_disposition="WRITE_TRUNCATE",
            outlets=[Asset(uri) for uri in cfg.output_assets] if emits else [],
        )

    def make_check_task(self):
        cfg = self.config
        return BigQueryCheckOperator(
            task_id="check",
            sql=f"SELECT COUNT(*) FROM `{cfg.project}.{cfg.dataset}.{cfg.table}`",
            use_legacy_sql=False,
            outlets=[Asset(uri) for uri in cfg.output_assets],
        )
