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

    @classmethod
    def from_json(cls, text: str, base_dir=None, env: str = "dev") -> "DagConfig":
        """Render flow.json as a Jinja template, then build the config from it.

        Lets a flow reference ``{{ env }}`` in flow.json itself (e.g. in its target
        project). No per-environment wiring yet — ``env`` always resolves to ``"dev"``;
        picking the real environment is future work.
        """
        import json

        from jinja2 import Template

        data = json.loads(Template(text).render(env=env))
        return cls.from_dict(data, base_dir=base_dir)

    @classmethod
    def validate(cls, data: dict, base_dir=None) -> list[str]:
        """Return a flow's validation errors (empty list if valid).

        The single source of truth: it just builds the config via ``from_dict`` and turns
        any failure into a message, so callers (e.g. a CI step) never re-implement the
        rules. Call it on the kind's config — e.g. ``IngestionConfig.validate(data, base_dir)``.
        """
        try:
            cls.from_dict(data, base_dir=base_dir)
        except Exception as exc:  # noqa: BLE001 — surface the message, whatever the cause
            return [str(exc)]
        return []

    @staticmethod
    def _base_fields(data: dict) -> dict:
        """Extract the fields common to every flow kind from a raw config dict — the
        scheduling/identity fields and the optional ``resources`` block. Each kind's
        ``from_dict`` reuses this so the resource/common parsing lives in one place.
        """
        resources = data.get("resources", {}) or {}
        return dict(
            name=data.get("name", ""),
            schedule=data.get("schedule"),
            timezone=data.get("timezone", "UTC"),
            tags=list(data.get("tags", [])),
            input_assets=list(data.get("input_assets", [])),
            pool=resources.get("pool"),
            priority_weight=resources.get("priority_weight"),
            weight_rule=resources.get("weight_rule"),
            queue=resources.get("queue"),
            max_active_tasks=resources.get("max_active_tasks"),
            max_active_runs=resources.get("max_active_runs"),
        )
