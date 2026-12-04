from dagbuilders.config import DagConfig
from dagbuilders.dataform.config import DataformConfig

__all__ = ["DagConfig", "DataformConfig", "DagBuilder", "DataformBuilder"]


def __getattr__(name):
    # The builders import Airflow; expose them lazily so that importing the
    # config dataclasses works without an Airflow runtime installed.
    if name == "DagBuilder":
        from dagbuilders.builder import DagBuilder

        return DagBuilder
    if name == "DataformBuilder":
        from dagbuilders.dataform.builder import DataformBuilder

        return DataformBuilder
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
