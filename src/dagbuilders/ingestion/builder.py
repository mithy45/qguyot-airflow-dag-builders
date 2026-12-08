"""The ingestion flow builder.

    load_raw -> transform -> [check]

- ``load_raw`` loads the globbed source files into a **date-sharded** raw BigQuery table
  (``raw_table_YYYYMMDD``) — one operator, native GCS/BigQuery wildcard matching.
- ``transform`` runs the flow's ``transform.sql`` (an INSERT INTO the target, with the
  transformations), binding ``@run_date`` to the run's date.
- ``check`` (only when ``enable_check``) asserts the result with the flow's ``check.sql``.

Tasks and edges are **conditional on the config**. The SQL was read once into the config,
so the builder opens no file. The mother emits the single output Asset on ``end``.
"""
from __future__ import annotations

from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryInsertJobOperator,
    BigQueryCheckOperator,
)

from dagbuilders.builder import DagBuilder
from dagbuilders.ingestion.config import IngestionConfig


class IngestionBuilder(DagBuilder):
    kind = "ingestion"

    def __init__(self, config: IngestionConfig):
        super().__init__(config)

    @property
    def task_ids(self) -> list[str]:
        ids = ["load_raw", "transform"]
        if self.config.enable_check:
            ids.append("check")
        return ids

    def make_task(self, task_id: str):
        if task_id == "load_raw":
            return self.make_load_raw_task()
        if task_id == "transform":
            return self.make_transform_task()
        if task_id == "check":
            return self.make_check_task()
        raise ValueError(f"Unknown task: {task_id}")

    def get_dependencies(self) -> list[tuple[str, str]]:
        deps = [("load_raw", "transform")]
        if self.config.enable_check:
            deps.append(("transform", "check"))
        return deps

    # --- per-task operators ------------------------------------------------
    def make_load_raw_task(self):
        cfg = self.config
        return GCSToBigQueryOperator(
            task_id="load_raw",
            bucket=cfg.source_bucket,
            source_objects=[cfg.source_glob],                 # a glob, matched natively
            source_format=cfg.file_format,
            destination_project_dataset_table=f"{cfg.project}.{cfg.raw_table}_{{{{ ds_nodash }}}}",
            write_disposition="WRITE_TRUNCATE",
        )

    def make_transform_task(self):
        return BigQueryInsertJobOperator(
            task_id="transform",
            configuration={
                "query": {
                    "query": self.config.transform_sql,       # in-memory content of transform.sql
                    "useLegacySql": False,
                    "queryParameters": [
                        {
                            "name": "run_date",
                            "parameterType": {"type": "STRING"},
                            "parameterValue": {"value": "{{ ds_nodash }}"},
                        }
                    ],
                }
            },
        )

    def make_check_task(self):
        return BigQueryCheckOperator(task_id="check", sql=self.config.check_sql, use_legacy_sql=False)
