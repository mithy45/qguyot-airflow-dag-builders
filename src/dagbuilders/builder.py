"""The mother builder.

`DagBuilder` instantiates the DAG **once** (as the private ``self._dag``) and owns
the two mandatory bookend tasks — a ``start`` and an ``end`` ``EmptyOperator``.

``build()`` takes no argument. It reads ``get_parsing_context().task_id``:

- On the worker, the DAG file is parsed for a **single task** right before it runs;
  ``task_id`` is set, so we generate a **minimalist DAG with only that task**.
- Otherwise (scheduler/UI parse) ``task_id`` is ``None`` and we build the whole DAG:
  the mother creates ``start`` and ``end``, and the subclass wires its own tasks and
  dependencies between them via ``wire()``.

A flow-kind subclass implements:
- ``make_task(task_id)`` — return the single operator for one task id, and
- ``wire(start, end)`` — create the tasks and set the dependencies.
"""
from __future__ import annotations

import pendulum

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.sdk import Asset, get_parsing_context

from .config import DagConfig


class DagBuilder:
    kind: str = "base"

    def __init__(self, config: DagConfig):
        self.config = config
        self._dag = self._init_dag()  # the DAG is instantiated exactly once

    def _schedule(self):
        """Input Assets drive data-aware scheduling; otherwise fall back to the cron."""
        if self.config.input_assets:
            return [Asset(uri) for uri in self.config.input_assets]
        return self.config.schedule

    def _init_dag(self) -> DAG:
        return DAG(
            dag_id=self.config.name,
            schedule=self._schedule(),
            start_date=pendulum.datetime(2024, 1, 1, tz=self.config.timezone),
            catchup=False,
            tags=[self.kind, *self.config.tags],
        )

    def build(self) -> DAG:
        task_id = get_parsing_context().task_id
        with self._dag:
            if task_id is not None:
                # Worker parsing one task — build only that task.
                self._make(task_id)
            else:
                # Whole DAG: the mother adds start/end, the subclass wires the rest.
                start = EmptyOperator(task_id="start")
                end = EmptyOperator(task_id="end")
                self.wire(start, end)
        return self._dag

    def _make(self, task_id: str):
        if task_id in ("start", "end"):
            return EmptyOperator(task_id=task_id)
        return self.make_task(task_id)

    # --- the subclass implements these -------------------------------------
    def make_task(self, task_id: str):
        """Return the single operator for ``task_id`` (one task = one operator)."""
        raise NotImplementedError("a flow-kind builder must implement make_task()")

    def wire(self, start: EmptyOperator, end: EmptyOperator) -> None:
        """Create this kind's tasks and set their dependencies, between start and end."""
        raise NotImplementedError("a flow-kind builder must implement wire()")
