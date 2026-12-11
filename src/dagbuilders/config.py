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
    """Fields shared by every flow kind.

    ``input_assets`` is optional: when set, the flow is data-aware scheduled on those
    Assets. The resource fields are optional too; left unset they fall back to Airflow's
    defaults (default_pool, priority_weight=1, weight_rule="downstream", the default queue,
    and the environment-level max_active_* limits). The mother applies the per-task ones
    (pool/priority_weight/weight_rule/queue) to every task via the DAG's ``default_args``.
    ``weight_rule`` is one of "downstream" (default), "upstream" or "absolute";
    ``max_active_tasks`` and ``max_active_runs`` are DAG-level concurrency limits (concurrent
    tasks, then concurrent runs).
    """

    name: str
    schedule: str | None = None
    timezone: str = "UTC"
    tags: list[str] = field(default_factory=list)
    input_assets: list[str] = field(default_factory=list)

    pool: str | None = None
    priority_weight: int | None = None
    weight_rule: str | None = None
    queue: str | None = None
    max_active_tasks: int | None = None
    max_active_runs: int | None = None

    def __post_init__(self) -> None:
        """Validate the whole config at once (not fail-fast): ``_errors`` collects every
        error, then one ValueError lists them all. A kind extends ``_errors``, never this."""
        errors = self._errors()
        if errors:
            raise ValueError("\n".join(errors))

    def _errors(self) -> list[str]:
        """Every validation error for this config (empty list = valid). The single place
        the rules live; a kind adds its own via ``super()._errors()``. Keep each message on
        a single line — ``validate`` splits the raised message back on newlines."""
        errors: list[str] = []
        if not self.name:
            errors.append("config error: 'name' is required")
        return errors

    @classmethod
    def from_dict(cls, data: dict, base_dir=None) -> "DagConfig":
        """Build (and validate) a config from a raw flow.json dict.

        Implemented by each kind (see ``dagbuilders/<kind>/config.py``). The base class only
        declares the contract so ``from_json``/``validate``/``validate_json`` have a single
        entry point — call them on a kind (e.g. ``IngestionConfig.validate(...)``), never on
        the bare ``DagConfig``.
        """
        raise NotImplementedError(
            "a flow-kind config must implement from_dict() — call from_json/validate on a "
            "kind (e.g. IngestionConfig), not on the base DagConfig"
        )

    @staticmethod
    def _render_json(text: str, env: str) -> dict:
        """Render flow.json as a Jinja template (so a flow can reference ``{{ env }}``
        anywhere, e.g. in its target project) and parse the result. The single place the
        templating happens, shared by ``from_json`` and ``validate_json``."""
        import json

        from jinja2 import Template

        return json.loads(Template(text).render(env=env))

    @classmethod
    def from_json(cls, text: str, base_dir=None, env: str = "dev") -> "DagConfig":
        """Render flow.json as a Jinja template, then build the config from it.

        Lets a flow reference ``{{ env }}`` in flow.json itself (e.g. in its target
        project). No per-environment wiring yet — ``env`` always resolves to ``"dev"``;
        picking the real environment is future work.
        """
        return cls.from_dict(cls._render_json(text, env), base_dir=base_dir)

    @classmethod
    def validate(cls, data: dict, base_dir=None) -> list[str]:
        """Return a flow's validation errors (empty list if valid).

        The single source of truth: it builds the config via ``from_dict`` and returns the
        rule violations, so callers (e.g. a CI step) never re-implement the rules. Call it on
        the kind's config — e.g. ``IngestionConfig.validate(data, base_dir)``.

        Only ``ValueError`` (the validation failures raised by ``_errors``) is caught and
        turned into messages. Any other exception is **not** a config problem but a bug in the
        library (or truly broken input) — it propagates on purpose, so a crash is never
        silently reported to the user as "your flow is invalid".

        Not fail-fast: ``from_dict`` builds the config, whose ``_errors`` collects **every**
        broken rule and raises them joined by newlines; this splits them back out, so a
        caller sees all the errors in one pass.
        """
        try:
            cls.from_dict(data, base_dir=base_dir)
        except ValueError as exc:
            return str(exc).split("\n")
        return []

    @classmethod
    def validate_json(cls, text: str, base_dir=None, env: str = "dev") -> list[str]:
        """Validate the **rendered** flow.json — the same template-expanded config the DAG
        is built from at runtime (``from_json``), so a validation endpoint and Composer check
        the exact same object instead of the raw, un-rendered text. Collect-all-errors like
        ``validate``.

        Only the two genuine input failures are caught — invalid JSON (a ``ValueError``) and a
        broken ``{{ ... }}`` template (a jinja2 ``TemplateError``), both the flow's own doing.
        Anything else propagates, same as ``validate``.
        """
        import jinja2

        try:
            data = cls._render_json(text, env)
        except (ValueError, jinja2.TemplateError) as exc:
            return [f"config error: flow.json is invalid after templating: {exc}"]
        return cls.validate(data, base_dir=base_dir)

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
