"""The Dataform flow builder.

Tasks and dependencies are **conditional on the config** - enabling validation adds
a ``validate`` task between ``compile`` and ``run_dataform``, and the edges change
with it. The mother applies those edges (including the ones to ``start``/``end``).

The Dataform run goes through the managed Dataform API operators (compile, then
invoke) - directly in the task, with **no Cloud Run job** in the middle. The run
task declares the flow's output Assets as ``outlets``. One task = one operator.
"""
from __future__ import annotations

from airflow.sdk import Asset
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.dataform import (
    DataformCreateCompilationResultOperator,
    DataformCreateWorkflowInvocationOperator,
)

from dagbuilders.builder import DagBuilder
from dagbuilders.dataform.config import DataformConfig


def _validate_compilation(**_):
    """Placeholder validation gate (e.g. assert the compilation has no errors)."""
    return True


class DataformBuilder(DagBuilder):
    kind = "dataform"

    def __init__(self, config: DataformConfig):
        super().__init__(config)

    @property
    def task_ids(self) -> list[str]:
        ids = ["compile"]
        if self.config.enable_validation:
            ids.append("validate")
        ids.append("run_dataform")
        return ids

    def make_task(self, task_id: str):
        if task_id == "compile":
            return self.make_compile_task()
        if task_id == "validate":
            return self.make_validation_task()
        if task_id == "run_dataform":
            return self.make_run_task()
        raise ValueError(f"Unknown task: {task_id}")

    def get_dependencies(self) -> list[tuple[str, str]]:
        dependencies = [("start", "compile")]
        if self.config.enable_validation:
            dependencies.extend([
                ("compile", "validate"),
                ("validate", "run_dataform"),
            ])
        else:
            dependencies.append(("compile", "run_dataform"))
        dependencies.append(("run_dataform", "end"))
        return dependencies

    # --- per-task operators ------------------------------------------------
    def make_compile_task(self):
        cfg = self.config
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

    def make_validation_task(self):
        return PythonOperator(task_id="validate", python_callable=_validate_compilation)

    def make_run_task(self):
        cfg = self.config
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
