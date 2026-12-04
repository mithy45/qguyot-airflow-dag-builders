from dagbuilders.config import DagConfig
from dagbuilders.ingestion.config import IngestionConfig

__all__ = ["DagConfig", "IngestionConfig", "DagBuilder", "IngestionBuilder"]


def __getattr__(name):
    # The builders import Airflow; expose them lazily so that importing the
    # config dataclasses works without an Airflow runtime installed.
    if name == "DagBuilder":
        from dagbuilders.builder import DagBuilder

        return DagBuilder
    if name == "IngestionBuilder":
        from dagbuilders.ingestion.builder import IngestionBuilder

        return IngestionBuilder
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
