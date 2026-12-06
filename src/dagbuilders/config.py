"""Configuration common to every flow, whatever its kind.

Each flow kind extends this with its own self-validating config dataclass (see
``dagbuilders/<kind>/config.py``).

Note: a flow's **output Asset is never configured**. Every DAG produces exactly one,
named after ``name``, emitted by the mother's ``end`` task — see ``DagBuilder``.
"""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class DagConfig:
    name: str
    schedule: str | None = None
    timezone: str = "UTC"
    tags: list[str] = field(default_factory=list)
    # Optional input Assets: when set, the flow is data-aware scheduled on them.
    input_assets: list[str] = field(default_factory=list)

    # --- resource management ------------------------------------------------
    # Each flow may declare these; left unset, they fall back to Airflow's defaults
    # (default_pool, priority_weight=1, weight_rule="downstream", the default queue,
    # and the environment-level max_active_* limits). The mother applies the per-task
    # ones to *every* task via the DAG's default_args.
    pool: str | None = None
    priority_weight: int | None = None
    weight_rule: str | None = None       # "downstream" (default) | "upstream" | "absolute"
    queue: str | None = None
    max_active_tasks: int | None = None  # DAG-level: concurrent tasks for this DAG
    max_active_runs: int | None = None   # DAG-level: concurrent runs of this DAG

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError("config error: 'name' is required")
