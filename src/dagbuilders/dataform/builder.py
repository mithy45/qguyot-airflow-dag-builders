"""The Dataform flow builder.

Whole DAG: ``start >> compile >> run_dataform >> end`` — the dependencies are
owned here, in the subclass.

The Dataform run goes through the managed Dataform API operators (compile, then
invoke) — directly in the task, with **no Cloud Run job** in the middle. The run
task declares the flow's output Assets as ``outlets``, so finishing it updates
those Assets and triggers any downstream flow scheduled on them. One task = one
operator.
"""
from __future__ import annotations

from airflow.operators.empty import EmptyOperator
from airflow.sdk import Asset
from airflow.providers.google.cloud.operators.dataform import (
    DataformCreateCompilationResultOperator,
    DataformCreateWorkflowInvocationOperator,
)

from ..builder import DagBuilder
from .config import DataformConfig


class DataformBuilder(DagBuilder):
    kind = "dataform"

    def __init__(self, config: DataformConfig):
        super().__init__(config)

    def make_task(self, task_id: str):
        cfg = self.config

        if task_id == "compile":
            return DataformCreateCompilationResultOperator(
                task_id="compile",
                project_id=cfg.project,
                region=cfg.region,
                repository_id=cfg.repository,
                compilation_result={
                    "git_commitish": "main",
                    "code_compilation_config": {"vars": cfg.vars},
                },
            )

        if task_id == "run_dataform":
            return DataformCreateWorkflowInvocationOperator(
                task_id="run_dataform",
                project_id=cfg.project,
                region=cfg.region,
                repository_id=cfg.repository,
                outlets=[Asset(uri) for uri in cfg.output_assets],
                workflow_invocation={
                    "compilation_result": "{{ ti.xcom_pull('compile')['name'] }}",
                    "invocation_config": {
                        "included_tags": [cfg.dataform_tag] if cfg.dataform_tag else []
                    },
                },
            )

        raise ValueError(f"unknown task_id for the Dataform flow: {task_id!r}")

    def wire(self, start: EmptyOperator, end: EmptyOperator) -> None:
        compile_result = self.make_task("compile")
        run_dataform = self.make_task("run_dataform")
        start >> compile_result >> run_dataform >> end
