"""Integrated configuration-to-audit profiling, with injected Spark and persistence."""

from dataclasses import dataclass

from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.exceptions import ConfigurationError
from lakehouse_framework.config import DatasetConfig
from lakehouse_framework.ingestion import FileDiscovery, FileInventory
from lakehouse_framework.monitoring import AuditExecution, AuditRecord, get_structured_logger
from lakehouse_framework.profiling.engine import DatasetProfile, ProfileOptions, profile_dataframe
from lakehouse_framework.profiling.schema import SchemaInspection, read_source


@dataclass(frozen=True)
class ProfileRun:
    dataset_name: str
    inventory: FileInventory
    schema: SchemaInspection
    profile: DatasetProfile
    audit: AuditRecord

    def to_dict(self) -> dict:
        return {
            "dataset_name": self.dataset_name,
            "inventory": self.inventory.to_dict(),
            "schema": self.schema.to_dict(),
            "profile": self.profile.to_dict(),
            "audit": self.audit.to_dict(),
        }


def profile_dataset(
    spark,
    configuration: DatasetConfig,
    context: ExecutionContext,
    *,
    discovery: FileDiscovery | None = None,
    audit_sink=None,
    logger=None,
    options: ProfileOptions | None = None,
    schema=None,
) -> ProfileRun:
    """Profile one enabled file dataset; record real start/completion/failure events."""
    if configuration.environment.name != context.environment:
        raise ConfigurationError("Execution context and dataset environments must agree.")
    if not configuration.execution.enabled or configuration.source.type != "file":
        raise ConfigurationError("Profiling requires an enabled file dataset.")
    discovery = FileDiscovery() if discovery is None else discovery
    logger = get_structured_logger("lakehouse.profiling", context) if logger is None else logger
    audit = AuditExecution(context, configuration.name, audit_sink)
    audit.start()
    try:
        inventory = discovery.discover_dataset(configuration)
        logger.log(
            "INFO",
            "source_discovered",
            details={
                "file_count": len(inventory.files),
                "size_bytes": inventory.total_size_bytes,
            },
        )
        source = read_source(spark, configuration.source, files=inventory.files, schema=schema)
        inspection = source.inspect()
        profile = profile_dataframe(source.dataframe, options=options)
        completed = audit.complete(profile.record_count)
    except Exception as error:
        audit.fail(error)
        logger.log("ERROR", "profiling_failed", error=error)
        raise
    logger.log(
        "INFO",
        "profiling_completed",
        details={
            "record_count": profile.record_count,
            "column_count": profile.column_count,
        },
    )
    return ProfileRun(configuration.name, inventory, inspection, profile, completed)
