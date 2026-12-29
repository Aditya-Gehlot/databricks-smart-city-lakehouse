"""Native file discovery and reusable non-destructive batch Delta ingestion."""

from lakehouse_framework.ingestion.discovery import (
    DiscoveredFile,
    FileDiscovery,
    FileInventory,
    identify_format,
)

__all__ = ["DiscoveredFile", "FileDiscovery", "FileInventory", "identify_format"]


# Keep Spark/profiling imports lazy so discovery works without optional platforms.
def __getattr__(name):
    if name in {"BatchFileIngestion", "BatchIngestionResult"}:
        from lakehouse_framework.ingestion import batch

        return getattr(batch, name)
    raise AttributeError(name)


__all__ += ["BatchFileIngestion", "BatchIngestionResult"]
