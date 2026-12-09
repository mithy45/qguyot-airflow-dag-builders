"""The ingestion flow builder.

    load_raw -> transform -> [check]

- ``load_raw`` loads the globbed source files into the raw table the flow names itself in
  ``params.raw`` (nothing derived — ``load_raw``'s own destination is
  ``<params.raw>_{{ ds_nodash }}``).
- ``transform`` runs the flow's ``transform.sql`` (an INSERT INTO the target). The target's
  ``project`` / ``dataset`` / ``table`` plus whatever the flow put in ``params`` (including
  ``raw``) are injected as Jinja params, so the SQL never hard-codes the destination —
  flow.json stays the sole source of truth. ``@run_date`` is bound to the run's date.
- ``check`` (only when ``enable_check``) asserts the result with the flow's ``check.sql``.

The SQL was read once into the config, so the builder opens no file. The mother emits the
single output Asset on ``end``.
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

    @property
    def _sql_params(self) -> dict:
        """What the flow's SQL can reference: ``project`` / ``dataset`` / ``table`` — the
        target, for the INSERT INTO destination — plus whatever the flow put in its own
        ``params`` dict (e.g. ``raw``, the raw staging source for the FROM clause). The
        config never derives any of it: flow.json is the only source of truth."""
        cfg = self.config
        return {"project": cfg.project, "dataset": cfg.dataset, "table": cfg.table, **cfg.params}

    # --- per-task operators ------------------------------------------------
    def make_load_raw_task(self):
        cfg = self.config
        return GCSToBigQueryOperator(
            task_id="load_raw",
            bucket=cfg.bucket,
            source_objects=[cfg.glob],                        # a glob, matched natively
            source_format=cfg.file_format,
            # the flow names its own raw table in params.raw — nothing derived here
            destination_project_dataset_table=f"{cfg.params['raw']}_{{{{ ds_nodash }}}}",
            write_disposition="WRITE_TRUNCATE",
        )

    def make_transform_task(self):
        return BigQueryInsertJobOperator(
            task_id="transform",
            params=self._sql_params,                          # {{ params.project }}/{{ params.dataset }}/{{ params.table }}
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
        return BigQueryCheckOperator(
            task_id="check",
            params=self._sql_params,                          # project/dataset/table usable in check.sql
            sql=self.config.check_sql,
            use_legacy_sql=False,
        )
