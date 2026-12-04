"""The mother builder.

`DagBuilder` instantiates the DAG **once** (as the private ``self._dag``) and drives
the build. ``build()`` takes no argument and reads ``get_parsing_context().task_id``:

- On the worker, the DAG file is parsed for a **single task**; ``task_id`` is set, so
  only that task is built (a minimalist DAG that keeps parsing cheap).
- Otherwise the whole DAG is built: the mother creates ``start``/``end`` and all of the
  kind's tasks, then **applies the dependencies** the subclass declares.

A flow-kind subclass provides three things:
- ``task_ids`` — a property listing its tasks (may depend on the config),
- ``make_task(task_id)`` — return the single operator for a task id,
- ``get_dependencies()`` — the edges ``(upstream, downstream)``, including the ones to
  ``start`` and ``end``. The mother is what actually wires them.
"""
from __future__ import annotations

import pendulum

from airflow import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Asset, get_parsing_context

from dagbuilders.config import DagConfig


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
        parsing_context = get_parsing_context()

        with self._dag:
            tasks = {}
            task_id = parsing_context.task_id

            if task_id is not None:
                # Parsing triggered for one precise task: build only that task.
                tasks[task_id] = self._build_task(task_id)
            else:
                # Normal scheduler parse: build the whole DAG. The mother imposes a
                # start and an end task on every DAG; the kind fills in between.
                tasks["start"] = self._build_task("start")
                tasks["end"] = self._build_task("end")
                for task_id in self.task_ids:
                    tasks[task_id] = self._build_task(task_id)

                self.set_dependencies(tasks)

        return self._dag

    def _build_task(self, task_id: str):
        """Build any task by id. `start`/`end` are the mother's own tasks. They are
        EmptyOperators here, but nothing forces that — each is an explicit choice, so a
        kind could just as well give start/end a real operator."""
        if task_id == "start":
            return EmptyOperator(task_id="start")
        if task_id == "end":
            return EmptyOperator(task_id="end")
        return self.make_task(task_id)

    def set_dependencies(self, tasks: dict) -> None:
        """Apply the edges declared by the subclass — this is where start/end get chained."""
        for upstream, downstream in self.get_dependencies():
            tasks[upstream] >> tasks[downstream]

    # --- the subclass implements these -------------------------------------
    @property
    def task_ids(self) -> list[str]:
        raise NotImplementedError("a flow-kind builder must define the task_ids property")

    def make_task(self, task_id: str):
        """Return the single operator for ``task_id`` (one task = one operator)."""
        raise NotImplementedError("a flow-kind builder must implement make_task()")

    def get_dependencies(self) -> list[tuple[str, str]]:
        """Return the (upstream, downstream) edges, including those to start and end."""
        raise NotImplementedError("a flow-kind builder must implement get_dependencies()")
