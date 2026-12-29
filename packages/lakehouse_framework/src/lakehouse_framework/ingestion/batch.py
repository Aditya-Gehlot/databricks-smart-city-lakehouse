"""Reusable configuration-driven batch file ingestion with injected Spark.

Append rereads all selected files on every execution, including retries. Duplicate
rows/files are retained. No exactly-once or cross-table transaction is promised.
Only append and errorifexists are supported; overwrite and merge are rejected.
"""

from collections.abc import Mapping
from dataclasses import dataclass

from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.common.exceptions import (
    ConfigurationError,
    IngestionError,
    ValidationError,
)
from lakehouse_framework.config import DatasetConfig
from lakehouse_framework.ingestion.discovery import FileDiscovery, FileInventory
from lakehouse_framework.monitoring import (
    AuditExecution,
    AuditRecord,
    DatasetRegistry,
    get_structured_logger,
)
from lakehouse_framework.monitoring.delta import _quoted_table
from lakehouse_framework.profiling.engine import DatasetProfile, ProfileOptions, profile_dataframe
from lakehouse_framework.profiling.schema import SchemaInspection, read_source

METADATA_COLUMNS = (
    "_lh_run_id",
    "_lh_batch_id",
    "_lh_dataset",
    "_lh_ingested_at",
    "_lh_source_file",
    "_lh_source_size",
    "_lh_source_modified_at",
)


@dataclass(frozen=True)
class BatchIngestionResult:
    dataset_name: str
    destination: str
    inventory: FileInventory
    schema: SchemaInspection
    profile: DatasetProfile
    audit: AuditRecord
    written_records: int

    def to_dict(self) -> dict:
        return {
            "dataset_name": self.dataset_name,
            "destination": self.destination,
            "inventory": self.inventory.to_dict(),
            "schema": self.schema.to_dict(),
            "profile": self.profile.to_dict(),
            "audit": self.audit.to_dict(),
            "written_records": self.written_records,
            "repeat_behavior": "append_replays_selected_files_without_deduplication",
        }


def validate_batch_configuration(configuration: DatasetConfig, context: ExecutionContext) -> dict:
    """Validate all supported intentions/options before touching Spark or a destination."""
    if not isinstance(configuration, DatasetConfig) or not isinstance(context, ExecutionContext):
        raise ConfigurationError("Batch ingestion requires dataset configuration and context.")
    if configuration.environment.name != context.environment:
        raise ConfigurationError("Execution context and dataset environments must agree.")
    if not configuration.execution.enabled or configuration.source.type != "file":
        raise ConfigurationError("Batch ingestion requires an enabled file dataset.")
    if configuration.source.format not in {"csv", "json", "parquet"}:
        raise ConfigurationError("Batch ingestion supports CSV, JSON and Parquet only.")
    if configuration.destination.write_mode not in {"append", "errorifexists"}:
        raise ConfigurationError("Batch ingestion supports append and errorifexists only.")
    # Disable implicit schema evolution, path overrides and arbitrary writer behavior.
    if configuration.destination.options:
        raise ConfigurationError("Initial batch ingestion does not accept destination options.")
    selection = configuration.execution.parameters.get("discovery", {})
    if not isinstance(selection, Mapping):
        raise ConfigurationError("Discovery selection must be a mapping.")
    options = dict(selection)
    allowed = {"pattern", "recursive", "include_hidden", "max_files", "max_entries", "max_depth"}
    if set(options) - allowed:
        raise ConfigurationError("Unsupported discovery selection option.")
    reader = {key.casefold(): value for key, value in configuration.source.options.items()}
    if str(reader.get("mode", "FAILFAST")).upper() != "FAILFAST":
        raise ConfigurationError(
            "Initial ingestion requires FAILFAST; rejected-row handling is deferred."
        )
    for flag in ("ignorecorruptfiles", "ignoremissingfiles"):
        if str(reader.get(flag, False)).lower() != "false":
            raise ConfigurationError(
                "Batch ingestion cannot silently ignore missing or corrupt files."
            )
    return options


def add_ingestion_metadata(dataframe, context: ExecutionContext, dataset_name: str):
    """Capture Spark-native file metadata before projection hides the metadata column."""
    if any(
        name.casefold().startswith("_lh_") or name.casefold() == "_metadata"
        for name in dataframe.columns
    ):
        raise ValidationError("Source columns collide with reserved ingestion metadata.")
    from pyspark.sql import functions as F

    return dataframe.select(
        "*",
        F.lit(context.run_id).alias("_lh_run_id"),
        F.lit(context.batch_id).alias("_lh_batch_id"),
        F.lit(dataset_name).alias("_lh_dataset"),
        F.current_timestamp().alias("_lh_ingested_at"),
        F.col("_metadata.file_path").alias("_lh_source_file"),
        F.col("_metadata.file_size").cast("long").alias("_lh_source_size"),
        F.col("_metadata.file_modification_time").alias("_lh_source_modified_at"),
    )


def write_delta_batch(spark, dataframe, table: str, write_mode: str) -> None:
    """Append without evolution, or create without replacing an existing table."""
    table = _quoted_table(table)
    if write_mode not in {"append", "errorifexists"}:
        raise ConfigurationError("Unsupported non-destructive write intention.")
    try:
        exists = spark.catalog.tableExists(table)
        actual = [(f.name, f.dataType) for f in spark.table(table).schema] if exists else None
        expected = [(f.name, f.dataType) for f in dataframe.schema]
    except Exception:
        raise IngestionError("Destination inspection failed; inspect secured Spark logs.") from None
    if exists and write_mode == "errorifexists":
        raise ConfigurationError("Destination already exists; create-only ingestion stopped.")
    if exists and actual != expected:
        raise ConfigurationError("Destination schema differs; implicit evolution is disabled.")
    try:
        # Serverless Spark Connect rejects the errorifexists alias; its canonical
        # error mode has the same non-overwriting, create-only semantics.
        spark_mode = "error" if write_mode == "errorifexists" else write_mode
        dataframe.write.format("delta").option("mergeSchema", "false").mode(spark_mode).saveAsTable(
            table
        )
    except Exception:
        raise IngestionError("Delta batch write failed; inspect secured Spark logs.") from None


class BatchFileIngestion:
    """Registry -> discovery -> schema/profile -> Delta write -> terminal audit.

    Files must remain immutable between discovery, profiling and the write. The
    engine checks the observed size/mtime again before committing. Callers must
    coordinate producers and serialize writers for a shared target. Data and
    control tables use separate transactions. A post-write audit failure surfaces
    DATA_COMMITTED_CONTROL_FAILURE so operators reconcile before any retry.
    """

    def __init__(
        self,
        spark,
        *,
        discovery=None,
        audit_sink=None,
        profile_store=None,
        tracker=None,
        reconciliation_store=None,
        quarantine_store=None,
    ):
        self.spark = spark
        self.discovery = FileDiscovery() if discovery is None else discovery
        self.audit_sink = audit_sink
        self.profile_store = profile_store
        self.tracker = tracker
        self.reconciliation_store = reconciliation_store
        self.quarantine_store = quarantine_store

    def run(
        self,
        registry: DatasetRegistry,
        dataset_name: str,
        context: ExecutionContext,
        *,
        schema=None,
        profile_options: ProfileOptions | None = None,
        logger=None,
        replay=None,
    ):
        configuration = registry.get(dataset_name, environment=context.environment)
        strategy = configuration.execution.parameters.get("strategy", "append")
        if strategy == "incremental":
            from lakehouse_framework.ingestion.incremental import IncrementalFileIngestion

            return IncrementalFileIngestion(
                self.spark,
                tracker=self.tracker,
                reconciliation_store=self.reconciliation_store,
                quarantine_store=self.quarantine_store,
                discovery=self.discovery,
                audit_sink=self.audit_sink,
                profile_store=self.profile_store,
            ).run(
                registry,
                dataset_name,
                context,
                schema=schema,
                profile_options=profile_options,
                replay=replay,
                logger=logger,
            )
        if strategy != "append" or replay is not None:
            raise ConfigurationError(
                "Unsupported ingestion strategy or replay outside incremental mode."
            )
        audit = AuditExecution(context, dataset_name, self.audit_sink)
        audit.start()
        committed = False
        logger = get_structured_logger("lakehouse.ingestion", context) if logger is None else logger
        try:
            selection = validate_batch_configuration(configuration, context)
            if schema is None:
                schema = configuration.execution.parameters.get("schema_ddl")
                if schema is not None and (not isinstance(schema, str) or not schema.strip()):
                    raise ConfigurationError("Configured schema_ddl must be a non-empty string.")
            if profile_options is None:
                settings = configuration.execution.parameters.get("profiling", {})
                if not isinstance(settings, Mapping):
                    raise ConfigurationError("Profiling settings must be a mapping.")
                settings = dict(settings)
                if isinstance(settings.get("columns"), list):
                    settings["columns"] = tuple(settings["columns"])
                try:
                    profile_options = ProfileOptions(**settings)
                except TypeError:
                    raise ConfigurationError("Unsupported profiling option.") from None
            inventory = self.discovery.discover_dataset(configuration, **selection)
            source = read_source(
                self.spark, configuration.source, files=inventory.files, schema=schema
            )
            inspection = source.inspect()
            profile = profile_dataframe(source.dataframe, options=profile_options)
            if self.profile_store is not None:
                self.profile_store.save(context, dataset_name, inventory, inspection, profile)
            enriched = add_ingestion_metadata(source.dataframe, context, dataset_name)
            if self.discovery.discover_dataset(configuration, **selection) != inventory:
                raise IngestionError(
                    "Source inventory changed before the write; ingestion stopped."
                )
            write_delta_batch(
                self.spark,
                enriched,
                configuration.destination.table,
                configuration.destination.write_mode,
            )
            committed = True
            completed = audit.complete(profile.record_count)
        except Exception as error:
            if committed:
                logger.log("ERROR", "data_committed_control_failure", error=error)
                raise IngestionError(
                    "Data committed but terminal audit failed; reconcile before retry.",
                    error_code="DATA_COMMITTED_CONTROL_FAILURE",
                ) from None
            try:
                audit.fail(error)
            except Exception:
                raise IngestionError(
                    "Ingestion failed and failure audit could not be persisted.",
                    error_code="FAILURE_AUDIT_UNAVAILABLE",
                ) from None
            logger.log("ERROR", "batch_ingestion_failed", error=error)
            raise
        logger.log(
            "INFO",
            "batch_ingestion_completed",
            details={
                "records": profile.record_count,
                "files": len(inventory.files),
            },
        )
        return BatchIngestionResult(
            dataset_name,
            configuration.destination.table,
            inventory,
            inspection,
            profile,
            completed,
            profile.record_count,
        )
