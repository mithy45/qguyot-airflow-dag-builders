"""The mother builder.

Every pattern builder inherits from `BaseDagBuilder`. The base owns everything
that should be identical across patterns — config access and validation, the DAG
envelope, data-aware scheduling on input Assets, and the "free" wrapper tasks
(start, outcome recording). A concrete pattern only implements `build()` and
contributes its own pattern-specific tasks. That is the whole point:
industrialize once, reuse everywhere, so a new pattern is a small, focused class
instead of a full DAG.
"""
from __future__ import annotations

from .plan import DagPlan, TaskSpec


class BaseDagBuilder:
    kind: str = "base"

    def __init__(self, config: dict):
        self.config = config
        self.errors: list[str] = []
        self.name: str = self.require("name")
        self.schedule: str | None = self.get("schedule")
        self.timezone: str = self.get("timezone", "UTC")
        self.extra_tags: list[str] = self.get("tags", [])
        # Optional: input Assets this flow consumes. When present, the flow is
        # scheduled on them (data-aware) rather than on its cron.
        self.input_assets: list[str] = self.get("input_assets", [])

    # --- config helpers -------------------------------------------------
    def get(self, key: str, default=None):
        return self.config.get(key, default)

    def require(self, key: str):
        value = self.config.get(key)
        if value in (None, ""):
            self.errors.append(f"missing required config: '{key}'")
        return value

    def validate(self) -> None:
        if self.errors:
            raise ValueError("invalid configuration:\n- " + "\n- ".join(self.errors))

    # --- DAG envelope ---------------------------------------------------
    def new_plan(self) -> DagPlan:
        return DagPlan(
            dag_id=self.name,
            # input Assets take precedence over the cron: the flow runs when its
            # inputs are refreshed, not on a clock.
            schedule=None if self.input_assets else self.schedule,
            timezone=self.timezone,
            tags=[self.kind, *self.extra_tags],
            input_assets=self.input_assets,
        )

    # --- shared "industrialized" tasks ---------------------------------
    def start_task(self) -> TaskSpec:
        return TaskSpec("start", "start")

    def record_task(self, outcome: str) -> TaskSpec:
        return TaskSpec(f"record_{outcome}", "record_outcome", {"outcome": outcome})

    # --- contract -------------------------------------------------------
    def build(self) -> DagPlan:
        raise NotImplementedError("a pattern builder must implement build()")
