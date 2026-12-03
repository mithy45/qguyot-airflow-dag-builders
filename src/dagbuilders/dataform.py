"""The Dataform pattern builder.

A flow is described by a single config. This builder turns it into a DAG that:
optionally waits on its **input Assets**, runs a Dataform transformation, and
emits its **output Assets** — Airflow's native, data-aware way to chain flows
(a downstream flow scheduled on those assets starts automatically).

Design choice: the Dataform run is a **direct task** that invokes the managed
Dataform API (compile + run a workspace). There is no Cloud Run job in the
middle — one less moving part to deploy, monitor and fail. The task *is* the
Dataform run, and it is the task that produces the output Assets.
"""
from __future__ import annotations

from .base import BaseDagBuilder
from .plan import DagPlan, TaskSpec


class DataformDagBuilder(BaseDagBuilder):
    kind = "dataform"

    def __init__(self, config: dict):
        super().__init__(config)
        # Output Assets produced by the run (Airflow asset outlets).
        self.output_assets: list[str] = self.get("output_assets", [])

        dataform = self.get("dataform", {}) or {}
        self.repository: str | None = dataform.get("repository")
        self.target_tag: str | None = dataform.get("tag")
        self.dataform_vars: dict = dataform.get("vars", {})
        if not self.repository:
            self.errors.append("missing required config: 'dataform.repository'")

    def run_dataform_task(self) -> TaskSpec:
        return TaskSpec(
            "run_dataform",
            "run_dataform",
            {
                "repository": self.repository,
                "tag": self.target_tag,
                "vars": self.dataform_vars,
                # the run task is what updates the output Assets on success
                "output_assets": self.output_assets,
            },
        )

    def build(self) -> DagPlan:
        self.validate()
        plan = self.new_plan()

        start = plan.add(self.start_task())
        run = plan.add(self.run_dataform_task())
        ok = plan.add(self.record_task("success"))
        ko = plan.add(self.record_task("failure"))

        # start -> run_dataform -> record_success ; run_dataform -> record_failure
        plan.chain(start.id, run.id, ok.id)
        plan.edge(run.id, ko.id)

        return plan
