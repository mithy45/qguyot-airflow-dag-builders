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

    def __post_init__(self) -> None:
        if not self.name:
            raise ValueError("config error: 'name' is required")
