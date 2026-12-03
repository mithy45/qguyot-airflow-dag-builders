"""Turn a `DagPlan` into a real Airflow DAG.

This is the only module that imports Airflow. It requires `apache-airflow` (3.x)
and `apache-airflow-providers-google`, so it is kept out of the unit tests (which
exercise the builders through their plans).

- Input Assets become the DAG's data-aware `schedule` (native asset scheduling).
- Output Assets become the run task's `outlets`, so finishing the run updates
  them and triggers any downstream flow scheduled on those assets.
- The Dataform run uses the managed Dataform API operators directly — no Cloud
  Run job.
"""
from __future__ import annotations

import pendulum

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.sdk import Asset
from airflow.providers.google.cloud.operators.dataform import (
    DataformCreateCompilationResultOperator,
    DataformCreateWorkflowInvocationOperator,
)

from .plan import DagPlan, TaskSpec


def _run_dataform(spec: TaskSpec):
    """Compile the repository then invoke the workflow — both via the managed
    Dataform API, straight from the task. The invocation declares the output
    Assets it produces."""
    outlets = [Asset(uri) for uri in spec.params.get("output_assets", [])]

    compile_result = DataformCreateCompilationResultOperator(
        task_id=f"{spec.id}__compile",
        repository_id=spec.params["repository"],
        compilation_result={
            "git_commitish": "main",
            "code_compilation_config": {"vars": spec.params.get("vars", {})},
        },
    )
    invoke = DataformCreateWorkflowInvocationOperator(
        task_id=spec.id,
        repository_id=spec.params["repository"],
        outlets=outlets,
        workflow_invocation={
            "compilation_result": "{{ task_instance.xcom_pull('%s__compile')['name'] }}" % spec.id,
            "invocation_config": {
                "included_tags": [spec.params["tag"]] if spec.params.get("tag") else []
            },
        },
    )
    compile_result >> invoke
    return invoke


def _make_task(spec: TaskSpec):
    if spec.kind == "run_dataform":
        return _run_dataform(spec)
    # Every other task kind is a lightweight marker/hook in this example.
    return EmptyOperator(task_id=spec.id)


def to_airflow_dag(plan: DagPlan) -> DAG:
    schedule = [Asset(uri) for uri in plan.input_assets] if plan.input_assets else plan.schedule

    with DAG(
        dag_id=plan.dag_id,
        schedule=schedule,
        start_date=pendulum.datetime(2024, 1, 1, tz=plan.timezone),
        catchup=False,
        tags=plan.tags,
    ) as dag:
        tasks = {spec.id: _make_task(spec) for spec in plan.tasks}
        for upstream, downstream in plan.edges:
            tasks[upstream] >> tasks[downstream]
    return dag
