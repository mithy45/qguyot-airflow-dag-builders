from dagbuilders.ingestion.config import IngestionConfig

__all__ = ["IngestionConfig", "IngestionBuilder"]


def __getattr__(name):
    """Expose the builder lazily — it imports Airflow, so importing the config
    dataclass works without an Airflow runtime installed."""
    if name == "IngestionBuilder":
        from dagbuilders.ingestion.builder import IngestionBuilder

        return IngestionBuilder
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
