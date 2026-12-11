"""The ingestion flow builder.

    load_raw -> transform -> [check]

- ``load_raw`` loads the globbed source files into the flow's own ``target`` (the config's
  top-level ``target``, not ``sql_params``) — the builder only appends the run's date to it
  (``<target.table>_{{ ds_nodash }}``).
- ``transform`` runs the flow's ``transform.sql`` (an INSERT INTO the SQL target). The
  flow's whole ``sql_params`` dict (``target`` and ``source``, each
  ``{project, dataset, table}``) is injected verbatim as Jinja params, so the SQL never
  hard-codes either table — flow.json stays the sole source of truth. ``@run_date`` is
  bound to the run's date.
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


class IngestionBuilder(DagBuilder):
    kind = "ingestion"

    @property
    def task_ids(self) -> list[str]:
        """``load_raw`` then ``transform``, plus ``check`` when the flow enables it."""
        ids = ["load_raw", "transform"]
        if self.config.enable_check:
            ids.append("check")
        return ids

    def make_task(self, task_id: str):
        """Dispatch a task id to its operator factory."""
        if task_id == "load_raw":
            return self.make_load_raw_task()
        if task_id == "transform":
            return self.make_transform_task()
        if task_id == "check":
            return self.make_check_task()
        raise ValueError(f"Unknown task: {task_id}")

    def get_dependencies(self) -> list[tuple[str, str]]:
        """The internal edges: ``load_raw -> transform``, plus ``transform -> check`` when
        the check is enabled."""
        deps = [("load_raw", "transform")]
        if self.config.enable_check:
            deps.append(("transform", "check"))
        return deps

    def make_load_raw_task(self):
        """Load the globbed source into the flow's own target table, to which the run's date
        is appended (``<table>_{{ ds_nodash }}``). ``autodetect`` is forced on because the raw
        staging has no declared schema and the operator's own default is off."""
        cfg = self.config
        target = cfg.target
        return GCSToBigQueryOperator(
            task_id="load_raw",
            bucket=cfg.bucket,
            source_objects=[cfg.glob],
            source_format=cfg.file_format,
            destination_project_dataset_table=f"{target['project']}.{target['dataset']}.{target['table']}_{{{{ ds_nodash }}}}",
            write_disposition="WRITE_TRUNCATE",
            autodetect=True,
        )

    def make_transform_task(self):
        """Run the flow's transform.sql, injecting ``sql_params`` as Jinja params and binding
        ``@run_date`` to the run's date."""
        return BigQueryInsertJobOperator(
            task_id="transform",
            params=self.config.sql_params,
            configuration={
                "query": {
                    "query": self.config.transform_sql,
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
        """Assert the result with the flow's check.sql. Unlike transform, check does not bind
        ``@run_date`` — a check.sql needing the run date must template it from the context
        (``{{ ds_nodash }}``)."""
        return BigQueryCheckOperator(
            task_id="check",
            params=self.config.sql_params,
            sql=self.config.check_sql,
            use_legacy_sql=False,
        )
