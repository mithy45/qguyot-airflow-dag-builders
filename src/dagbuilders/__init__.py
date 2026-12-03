from .config import DagConfig
from .dataform.config import DataformConfig

__all__ = ["DagConfig", "DataformConfig", "DagBuilder", "DataformBuilder"]


def __getattr__(name):
    # The builders import Airflow; expose them lazily so that importing the
    # config dataclasses works without an Airflow runtime installed.
    if name == "DagBuilder":
        from .builder import DagBuilder

        return DagBuilder
    if name == "DataformBuilder":
        from .dataform.builder import DataformBuilder

        return DataformBuilder
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
