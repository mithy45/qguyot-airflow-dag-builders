"""The ingestion flow builder.

    load_raw -> transform -> [check]

- ``load_raw`` loads the globbed source files into the raw table the flow names itself in
  ``sql_params.source`` (nothing derived — ``load_raw``'s own destination swaps ``source``'s
  trailing ``*`` for the run's date: ``<source minus "*">{{ ds_nodash }}``).
- ``transform`` runs the flow's ``transform.sql`` (an INSERT INTO the target). The flow's
  whole ``sql_params`` dict (``target`` and ``source``, each ``{project, dataset, table}``)
  is injected verbatim as Jinja params, so the SQL never hard-codes either table — flow.json
  stays the sole source of truth. ``@run_date`` is bound to the run's date.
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

    # --- per-task operators ------------------------------------------------
    def make_load_raw_task(self):
        cfg = self.config
        source = cfg.sql_params["source"]
        # the flow names its own raw table in sql_params.source — nothing derived except
        # swapping its trailing wildcard for the run's date.
        dated_table = source["table"].rstrip("*") + "{{ ds_nodash }}"
        return GCSToBigQueryOperator(
            task_id="load_raw",
            bucket=cfg.bucket,
            source_objects=[cfg.glob],                        # a glob, matched natively
            source_format=cfg.file_format,
            destination_project_dataset_table=f"{source['project']}.{source['dataset']}.{dated_table}",
            write_disposition="WRITE_TRUNCATE",
        )

    def make_transform_task(self):
        return BigQueryInsertJobOperator(
            task_id="transform",
            params=self.config.sql_params,                    # {{ params.target.* }} / {{ params.source.* }}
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
            params=self.config.sql_params,                    # target/source usable in check.sql
            sql=self.config.check_sql,
            use_legacy_sql=False,
        )
