"""The mother builder.

`DagBuilder` instantiates the DAG **once** (as the private ``self._dag``) and drives
the build. ``build()`` takes no argument and reads ``get_parsing_context().task_id``:

- On the worker, the DAG file is parsed for a **single task**; ``task_id`` is set, so
  only that task is built (a minimalist DAG that keeps parsing cheap).
- Otherwise the whole DAG is built: the mother creates ``start``/``end`` and all of the
  kind's tasks, applies the kind's **internal** edges, then **auto-connects start/end**.

Every DAG produces **exactly one output Asset**, named after the config's ``name`` and
emitted by the ``end`` task. It is never configured and never left to a kind — the mother
guarantees it. (An ``EmptyOperator`` carrying ``outlets`` is not fast-tracked by the
scheduler, so ``end`` really runs and emits the Asset once everything upstream succeeds.)

Symmetrically, the ``start`` task carries the flow's **optional input Assets** as
``inlets``. They are the only Assets a flow configures; when none are declared, ``start``
simply has no inlets.

The mother also owns **resource management**: a flow may declare a ``pool``,
``priority_weight``, ``weight_rule`` and ``queue`` (applied to every task via the DAG's
``default_args``) plus DAG-level ``max_active_tasks`` / ``max_active_runs``. Whatever the
flow leaves unset keeps Airflow's default — so one greedy flow can be boxed into a small
pool without any per-task boilerplate.

A flow-kind subclass provides three things, and **never mentions start/end**:
- ``task_ids`` — a property listing its tasks (may depend on the config),
- ``make_task(task_id)`` — return the single operator for a task id,
- ``get_dependencies()`` — the edges ``(upstream, downstream)`` **between its own tasks**.
  The mother wires those, then links ``start`` to the entry task(s) and the exit task(s)
  to ``end`` automatically.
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

    @property
    def output_asset(self) -> Asset:
        """The single output Asset every DAG produces — its name is the config name.
        Not configurable: one flow produces one Asset, identified by the flow's name."""
        return Asset(name=self.config.name)

    @property
    def input_assets(self) -> list[Asset]:
        """The (optional) input Assets the flow consumes — other flows' outputs, by name.
        Empty when the flow has no upstream dependency."""
        return [Asset(name=a) for a in self.config.input_assets]

    def _schedule(self):
        """Input Assets drive data-aware scheduling; otherwise fall back to the cron."""
        if self.input_assets:
            return self.input_assets
        return self.config.schedule

    def _default_args(self) -> dict:
        """Per-task resource policy for the whole DAG. Applied to *every* task through the
        DAG's ``default_args``, so a flow declares its pool/priority/queue once and the
        mother propagates it. Anything the config leaves unset keeps Airflow's default."""
        cfg = self.config
        args = {}
        if cfg.pool is not None:
            args["pool"] = cfg.pool
        if cfg.priority_weight is not None:
            args["priority_weight"] = cfg.priority_weight
        if cfg.weight_rule is not None:
            args["weight_rule"] = cfg.weight_rule
        if cfg.queue is not None:
            args["queue"] = cfg.queue
        return args

    def _init_dag(self) -> DAG:
        cfg = self.config
        kwargs = dict(
            dag_id=cfg.name,
            schedule=self._schedule(),
            start_date=pendulum.datetime(2024, 1, 1, tz=cfg.timezone),
            catchup=False,
            tags=[self.kind, *cfg.tags],
            default_args=self._default_args(),
        )
        # DAG-level limits: only override Airflow's defaults when the flow sets them.
        if cfg.max_active_tasks is not None:
            kwargs["max_active_tasks"] = cfg.max_active_tasks
        if cfg.max_active_runs is not None:
            kwargs["max_active_runs"] = cfg.max_active_runs
        return DAG(**kwargs)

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
        kind could just as well give start/end a real operator.

        ``start`` carries the flow's (optional) input Assets as ``inlets``, and ``end``
        carries its single output Asset as an ``outlet``. The outlet on ``end`` also keeps
        the scheduler from fast-tracking the empty task, so it runs and emits the Asset —
        which triggers any data-aware downstream flow."""
        if task_id == "start":
            return EmptyOperator(task_id="start", inlets=self.input_assets)
        if task_id == "end":
            return EmptyOperator(task_id="end", outlets=[self.output_asset])
        return self.make_task(task_id)

    def set_dependencies(self, tasks: dict) -> None:
        """Wire the kind's internal edges, then automatically connect ``start`` to the
        entry task(s) and the exit task(s) to ``end``. Subclasses never mention start/end:
        the mother injects those edges so no implementation has to repeat them."""
        deps = self.get_dependencies()
        for upstream, downstream in deps:
            tasks[upstream] >> tasks[downstream]

        has_upstream = {down for _, down in deps}
        has_downstream = {up for up, _ in deps}
        for task_id in self.task_ids:
            if task_id not in has_upstream:      # no internal upstream -> an entry task
                tasks["start"] >> tasks[task_id]
            if task_id not in has_downstream:    # no internal downstream -> an exit task
                tasks[task_id] >> tasks["end"]

    # --- the subclass implements these -------------------------------------
    @property
    def task_ids(self) -> list[str]:
        raise NotImplementedError("a flow-kind builder must define the task_ids property")

    def make_task(self, task_id: str):
        """Return the single operator for ``task_id`` (one task = one operator)."""
        raise NotImplementedError("a flow-kind builder must implement make_task()")

    def get_dependencies(self) -> list[tuple[str, str]]:
        """Return the (upstream, downstream) edges BETWEEN this kind's own tasks.
        Do NOT mention start/end — the mother connects them automatically."""
        raise NotImplementedError("a flow-kind builder must implement get_dependencies()")
