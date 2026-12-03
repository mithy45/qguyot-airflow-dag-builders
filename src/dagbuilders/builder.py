"""The mother builder.

`DagBuilder` owns the DAG envelope and the two mandatory bookend tasks — a
``start`` and an ``end`` ``EmptyOperator`` — that every flow gets for free.

``build()`` with no argument builds the **whole DAG**: ``start``, the pattern's
tasks, ``end``, wired in order. ``build(task_id=...)`` builds **only that one
task** inside the DAG — handy for Cloud Composer, where the DAG file is parsed
repeatedly and building a single task keeps parsing cheap.

A flow-kind subclass declares its task ids (``task_ids``) and implements
``make_task(task_id)`` to return the operator for each one.
"""
from __future__ import annotations

import pendulum

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.sdk import Asset

from .config import DagConfig


class DagBuilder:
    kind: str = "base"
    # Ordered ids of this flow kind's own tasks, placed between start and end.
    task_ids: list[str] = []

    def __init__(self, config: DagConfig):
        self.config = config

    def _schedule(self):
        """Input Assets drive data-aware scheduling; otherwise fall back to the cron."""
        if self.config.input_assets:
            return [Asset(uri) for uri in self.config.input_assets]
        return self.config.schedule

    def _dag(self) -> DAG:
        return DAG(
            dag_id=self.config.name,
            schedule=self._schedule(),
            start_date=pendulum.datetime(2024, 1, 1, tz=self.config.timezone),
            catchup=False,
            tags=[self.kind, *self.config.tags],
        )

    def _make(self, task_id: str):
        if task_id in ("start", "end"):
            return EmptyOperator(task_id=task_id)
        return self.make_task(task_id)

    def build(self, task_id: str | None = None) -> DAG:
        with self._dag() as dag:
            if task_id is not None:
                # Build only the requested task.
                self._make(task_id)
            else:
                # Build the whole DAG: start >> this kind's tasks... >> end.
                ids = ["start", *self.task_ids, "end"]
                tasks = [self._make(tid) for tid in ids]
                for upstream, downstream in zip(tasks, tasks[1:]):
                    upstream >> downstream
        return dag

    def make_task(self, task_id: str):
        """Return the operator for one of ``task_ids``."""
        raise NotImplementedError("a flow-kind builder must implement make_task()")
