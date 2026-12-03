"""A framework-agnostic description of a DAG.

The builders produce a `DagPlan` (pure data). An adapter then turns that plan
into a real Airflow DAG. Keeping the plan separate from Airflow means the
builder logic is trivial to unit-test without an Airflow runtime.
"""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class TaskSpec:
    id: str
    kind: str
    params: dict = field(default_factory=dict)


@dataclass
class DagPlan:
    dag_id: str
    schedule: str | None
    timezone: str
    tags: list[str] = field(default_factory=list)
    # If non-empty, the DAG is data-aware scheduled on these input Assets
    # (Airflow's native asset scheduling) instead of a cron.
    input_assets: list[str] = field(default_factory=list)
    tasks: list[TaskSpec] = field(default_factory=list)
    edges: list[tuple[str, str]] = field(default_factory=list)

    def add(self, task: TaskSpec) -> TaskSpec:
        self.tasks.append(task)
        return task

    def edge(self, upstream: str, downstream: str) -> None:
        self.edges.append((upstream, downstream))

    def chain(self, *task_ids: str) -> None:
        """Wire a sequence of task ids as a linear dependency chain."""
        for up, down in zip(task_ids, task_ids[1:]):
            self.edge(up, down)

    def task_ids(self) -> list[str]:
        return [t.id for t in self.tasks]
