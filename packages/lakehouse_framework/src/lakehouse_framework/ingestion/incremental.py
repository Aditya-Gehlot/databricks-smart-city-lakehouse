"""Single-writer, file-aware batch ingestion and conservative interrupted-write recovery.

Each file gets a new attempt. Writes to separate Delta tables are not atomic.
Uncertain attempts block selection, including replay, until explicitly recovered.
"""

from collections.abc import Mapping
from dataclasses import dataclass, replace

from lakehouse_framework.common.exceptions import (
    ConfigurationError,
    IngestionError,
    ValidationError,
)
from lakehouse_framework.common.helpers import generate_run_id, utc_now
from lakehouse_framework.ingestion.batch import validate_batch_configuration, write_delta_batch
from lakehouse_framework.ingestion.discovery import FileDiscovery, FileInventory
from lakehouse_framework.ingestion.quarantine import isolate_json_lines, quarantine_frame
from lakehouse_framework.ingestion.reconciliation import reconcile_counts
from lakehouse_framework.ingestion.tracking import (
    FileAttempt,
    ReplayRequest,
    identify_file,
    normalized_path,
    selection_action,
    transition,
)
from lakehouse_framework.monitoring import AuditExecution, get_structured_logger
from lakehouse_framework.monitoring.delta import _quoted_table
from lakehouse_framework.profiling import (
    ProfileOptions,
    inspect_schema,
    profile_dataframe,
    read_source,
)


@dataclass(frozen=True)
class IncrementalResult:
    dataset_name: str
    attempts: tuple[FileAttempt, ...]
    skipped_files: int
    accepted_records: int
    rejected_records: int
    audit: object

    def to_dict(self):
        return {
            "dataset_name": self.dataset_name,
            "attempts": [a.to_dict() for a in self.attempts],
            "skipped_files": self.skipped_files,
            "accepted_records": self.accepted_records,
            "rejected_records": self.rejected_records,
            "audit": self.audit.to_dict(),
        }


def incremental_settings(configuration):
    settings = configuration.execution.parameters.get("incremental", {})
    if not isinstance(settings, Mapping):
        raise ConfigurationError("Incremental settings must be a mapping.")
    defaults = {
        "changed_policy": "reject",
        "retry_failed": False,
        "max_hash_bytes": 64 * 1024 * 1024,
        "allow_weak_identity": False,
        "rejection_policy": "fail_batch",
        "required_fields": [],
    }
    if set(settings) - set(defaults):
        raise ConfigurationError("Unsupported incremental setting.")
    defaults.update(settings)
    if defaults["changed_policy"] not in {"reject", "process_new_version"} or defaults[
        "rejection_policy"
    ] not in {"fail_batch", "quarantine"}:
        raise ConfigurationError("Unsupported change or rejection policy.")
    for key in ("retry_failed", "allow_weak_identity"):
        if not isinstance(defaults[key], bool):
            raise ConfigurationError("Incremental flags must be boolean.")
    if (
        not isinstance(defaults["max_hash_bytes"], int)
        or isinstance(defaults["max_hash_bytes"], bool)
        or defaults["max_hash_bytes"] <= 0
    ):
        raise ConfigurationError("max_hash_bytes must be positive.")
    if not isinstance(defaults["required_fields"], (list, tuple)) or any(
        not isinstance(name, str) or not name for name in defaults["required_fields"]
    ):
        raise ConfigurationError("required_fields must be column names.")
    if defaults["required_fields"] and defaults["rejection_policy"] != "quarantine":
        raise ConfigurationError("required_fields currently requires the quarantine policy.")
    return defaults


def bronze_attempt_count(spark, attempt):
    from pyspark.sql import functions as F

    table = _quoted_table(attempt.destination)
    if not spark.catalog.tableExists(table):
        return 0, True
    frame = spark.table(table)
    required = {"_lh_attempt_id", "_lh_run_id", "_lh_batch_id", "_lh_dataset", "_lh_source_file"}
    if not required.issubset(frame.columns):
        return None, False
    frame = frame.filter(F.col("_lh_attempt_id") == attempt.attempt_id)
    total = frame.count()
    valid = frame.filter(
        (F.col("_lh_run_id") == attempt.run_id)
        & (F.col("_lh_batch_id") == attempt.batch_id)
        & (F.col("_lh_dataset") == attempt.dataset_name)
        & (F.col("_lh_source_file") == attempt.identity.path)
    ).count()
    return total, total == valid


def enrich_attempt(frame, attempt):
    from pyspark.sql import functions as F

    if any(
        name.casefold().startswith("_lh_") or name.casefold() == "_metadata"
        for name in frame.columns
    ):
        raise ValidationError("Source columns collide with reserved ingestion metadata.")
    # Exactly one selected physical file is read per attempt, including JSON Lines.
    values = {
        "_lh_run_id": attempt.run_id,
        "_lh_batch_id": attempt.batch_id,
        "_lh_dataset": attempt.dataset_name,
        "_lh_source_file": attempt.identity.path,
        "_lh_source_size": attempt.identity.size_bytes,
        "_lh_source_modified_at": attempt.identity.modified_at,
        "_lh_attempt_id": attempt.attempt_id,
    }
    return frame.select(
        "*",
        *[
            (F.lit(v).cast("long") if k == "_lh_source_size" else F.lit(v)).alias(k)
            for k, v in values.items()
        ],
        F.current_timestamp().alias("_lh_ingested_at"),
    )


class IncrementalFileIngestion:
    def __init__(
        self,
        spark,
        *,
        tracker,
        reconciliation_store,
        quarantine_store=None,
        discovery=None,
        audit_sink=None,
        profile_store=None,
    ):
        if tracker is None or reconciliation_store is None:
            raise ConfigurationError(
                "Incremental ingestion requires durable tracking and reconciliation stores."
            )
        self.spark = spark
        self.tracker = tracker
        self.reconciliation_store = reconciliation_store
        self.quarantine_store = quarantine_store
        self.discovery = FileDiscovery() if discovery is None else discovery
        self.audit_sink = audit_sink
        self.profile_store = profile_store

    def reconcile(self, attempt):
        bronze, valid = bronze_attempt_count(self.spark, attempt)
        quarantine, qvalid = (
            (0, True)
            if self.quarantine_store is None
            else self.quarantine_store.count_attempt(attempt)
        )
        record = reconcile_counts(
            attempt,
            bronze_records=bronze,
            quarantine_records=quarantine,
            metadata_valid=valid and qvalid,
        )
        self.reconciliation_store.write(record)
        return record

    def recover(self, attempt_id: str, *, authorized: bool = False):
        """Inspect actual attempt-attributed counts. Never append Bronze or quarantine.

        Call only after confirming the former writer has stopped. Missing rows
        after WRITE_INTENT remain ambiguous; this API never guesses a safe retry.
        A pre-intent interruption can be closed FAILED and subsequently retried.
        """
        if authorized is not True:
            raise ConfigurationError(
                "Recovery requires explicit operator authorization after stopping the old writer."
            )
        attempt = self.tracker.by_attempt(attempt_id)
        if attempt.status in {"SUCCEEDED", "SKIPPED", "FAILED"}:
            return attempt
        if attempt.failure_type == "SOURCE_CHANGED":
            raise IngestionError(
                "Source changed during persistence; manual investigation is required.",
                error_code="RECONCILIATION_REQUIRED",
            )
        from lakehouse_framework.common import ExecutionContext

        context = ExecutionContext(
            "ingestion_recovery",
            "recovery",
            environment=attempt.environment,
            metadata={
                "recovery_of_attempt": attempt.attempt_id,
                "original_run_id": attempt.run_id,
                "original_batch_id": attempt.batch_id,
            },
        )
        audit = AuditExecution(context, attempt.dataset_name, self.audit_sink)
        audit.start()
        if attempt.phase in {"DISCOVERED", "PREPARED"}:
            closed = transition(
                attempt,
                "FAILED",
                attempt.phase,
                failure_type="InterruptedBeforeWrite",
                completed_at=utc_now(),
            )
            audit.fail(IngestionError("Interrupted before persistence."))
        else:
            result = self.reconcile(attempt)
            if result.status != "MATCHED":
                closed = transition(
                    attempt,
                    "RECONCILIATION_REQUIRED",
                    attempt.phase,
                    failure_type="CountReconciliationFailed",
                )
                audit.fail(IngestionError("Count reconciliation requires investigation."))
            else:
                audit.complete(attempt.source_records, rejected_records=attempt.rejected_records)
                closed = transition(
                    attempt, "SUCCEEDED", "COMPLETE", failure_type=None, completed_at=utc_now()
                )
        self.tracker.write(closed)
        return closed

    def run(
        self,
        registry,
        dataset_name,
        context,
        *,
        schema=None,
        profile_options=None,
        replay: ReplayRequest | None = None,
        logger=None,
    ):
        configuration = registry.get(dataset_name, environment=context.environment)
        audit = AuditExecution(context, dataset_name, self.audit_sink)
        audit.start()
        logger = (
            get_structured_logger("lakehouse.incremental", context) if logger is None else logger
        )
        logger.log("INFO", "incremental_ingestion_started")
        results = []
        try:
            selection = validate_batch_configuration(configuration, context)
            if configuration.destination.write_mode != "append":
                raise ConfigurationError(
                    "Incremental mode requires append and a dedicated destination."
                )
            settings = incremental_settings(configuration)
            if settings["rejection_policy"] == "quarantine" and self.quarantine_store is None:
                raise ConfigurationError("Quarantine policy requires an injected quarantine store.")
            schema = (
                configuration.execution.parameters.get("schema_ddl") if schema is None else schema
            )
            if schema is not None and isinstance(schema, str) and not schema.strip():
                raise ConfigurationError("schema_ddl must be non-empty.")
            if profile_options is None:
                options = dict(configuration.execution.parameters.get("profiling", {}))
                if isinstance(options.get("columns"), list):
                    options["columns"] = tuple(options["columns"])
                profile_options = ProfileOptions(**options)
            inventory = self.discovery.discover_dataset(configuration, **selection)
            identities = [
                identify_file(
                    file,
                    max_hash_bytes=settings["max_hash_bytes"],
                    allow_weak_identity=settings["allow_weak_identity"],
                )
                for file in inventory.files
            ]
            if len({identity.path for identity in identities}) != len(identities):
                raise ValidationError("Discovery contains duplicate paths.")
            previous = self.tracker.latest(
                context.environment, dataset_name, tuple(i.path for i in identities)
            )
            if replay is not None and not isinstance(replay, ReplayRequest):
                raise ConfigurationError("Replay requires a validated ReplayRequest.")
            replay_paths = (
                set() if replay is None else {normalized_path(path) for path in replay.paths}
            )
            if replay_paths - {i.path for i in identities}:
                raise ConfigurationError(
                    "Replay path was not found in the configured discovery selection."
                )
            for file, identity in zip(inventory.files, identities, strict=True):
                if replay is not None and identity.path not in replay_paths:
                    continue
                prior = previous.get(identity.path)
                if prior is not None and (
                    prior.run_id == context.run_id or prior.batch_id == context.batch_id
                ):
                    raise ConfigurationError(
                        "Every execution must use new run and batch identifiers."
                    )
                action = selection_action(
                    identity,
                    prior,
                    changed_policy=settings["changed_policy"],
                    retry_failed=settings["retry_failed"],
                    replay=identity.path in replay_paths,
                )
                now = utc_now()
                attempt = FileAttempt(
                    generate_run_id(),
                    now,
                    generate_run_id(),
                    context.environment,
                    dataset_name,
                    identity,
                    configuration.destination.table,
                    prior.first_discovered_at if prior else now,
                    context.run_id,
                    context.batch_id,
                    previous_attempt_id=prior.attempt_id if prior else None,
                    replay_reason=replay.reason if replay else None,
                    retry_count=(prior.retry_count + 1) if action == "retry" else 0,
                    sequence=prior.sequence + 1 if prior else 0,
                    selection_reason=action,
                )
                if prior is not None and prior.destination != attempt.destination:
                    raise ConfigurationError(
                        "Tracked destination changed; use a separate dataset or reconcile first."
                    )
                if action == "skip":
                    data_attempt = self.tracker.by_attempt(
                        prior.data_attempt_id or prior.attempt_id
                    )
                    prior_counts = self.reconcile(data_attempt)
                    if data_attempt.status != "SUCCEEDED" or prior_counts.status != "MATCHED":
                        blocked = transition(
                            replace(data_attempt, sequence=prior.sequence + 1),
                            "RECONCILIATION_REQUIRED",
                            "CONTROLS_COMMITTED",
                            failure_type="PreviouslyCommittedRowsMismatch",
                        )
                        self.tracker.write(blocked)
                        raise IngestionError(
                            "Previously committed rows do not reconcile; skipping stopped.",
                            error_code="RECONCILIATION_REQUIRED",
                        )
                    attempt = transition(
                        attempt,
                        "SKIPPED",
                        "COMPLETE",
                        source_records=0,
                        parsed_records=0,
                        accepted_records=0,
                        rejected_records=0,
                        completed_at=utc_now(),
                        data_attempt_id=data_attempt.attempt_id,
                    )
                    self.tracker.write(attempt)
                    result = self.reconcile(attempt)
                    if result.status != "MATCHED":
                        raise IngestionError(
                            "Skipped execution contains unexpected destination rows."
                        )
                else:
                    attempt = replace(attempt, data_attempt_id=attempt.attempt_id)
                    attempt = self._process(
                        file, attempt, configuration, settings, schema, profile_options
                    )
                results.append(attempt)
            accepted = sum(a.accepted_records for a in results)
            rejected = sum(a.rejected_records for a in results)
            terminal = audit.complete(accepted + rejected, rejected_records=rejected)
            # Success is deliberately last: audit/control failures leave intents
            # blocking subsequent retries even when Bronze already committed.
            for attempt in results:
                if attempt.status != "SKIPPED":
                    self.tracker.write(
                        transition(attempt, "SUCCEEDED", "COMPLETE", completed_at=utc_now())
                    )
        except Exception as error:
            logger.log("ERROR", "incremental_ingestion_failed", error=error)
            try:
                audit.fail(error)
            except Exception:
                raise IngestionError(
                    "Control completion failed; reconcile processing history before retry.",
                    error_code="CONTROL_COMPLETION_FAILED",
                ) from None
            if isinstance(error, (ConfigurationError, IngestionError, ValidationError)):
                raise
            raise IngestionError(
                "Incremental ingestion failed; inspect secured diagnostics and processing history."
            ) from None
        logger.log(
            "INFO",
            "incremental_ingestion_completed",
            details={"accepted": accepted, "rejected": rejected, "files": len(results)},
        )
        return IncrementalResult(
            dataset_name,
            tuple(self.tracker.by_attempt(a.attempt_id) for a in results),
            sum(a.status == "SKIPPED" for a in results),
            accepted,
            rejected,
            terminal,
        )

    def _process(self, file, attempt, configuration, settings, schema, profile_options):
        from pyspark.sql import functions as F

        self.tracker.write(attempt)
        attempt = transition(attempt, "PROCESSING", "PREPARED")
        self.tracker.write(attempt)
        try:
            rejected = None
            if settings["rejection_policy"] == "quarantine":
                classified = isolate_json_lines(
                    self.spark,
                    configuration.source,
                    attempt.identity.path,
                    schema,
                    required_fields=settings["required_fields"],
                )
                metrics = classified.agg(
                    F.count("*").alias("total"),
                    F.sum(F.when(F.col("_lh_rejection_reason").isNotNull(), 1).otherwise(0)).alias(
                        "rejected"
                    ),
                ).first()
                total, rejected_count = metrics["total"], metrics["rejected"] or 0
                rejected = classified.filter(F.col("_lh_rejection_reason").isNotNull())
                frame = classified.filter(F.col("_lh_rejection_reason").isNull()).drop(
                    "_lh_rejection_reason"
                )
                inspection = inspect_schema(frame, mode="explicit")
            else:
                source = read_source(self.spark, configuration.source, files=(file,), schema=schema)
                frame, inspection = source.dataframe, source.inspect()
                total, rejected_count = None, 0
            profile = profile_dataframe(frame, options=profile_options)
            total = profile.record_count if total is None else total
            if total != profile.record_count + rejected_count:
                raise IngestionError("Parsing counts changed during profiling.")
            if self.profile_store is not None:
                self.profile_store.save(
                    type_context(attempt),
                    attempt.dataset_name,
                    FileInventory(configuration.source.path, (file,)),
                    inspection,
                    profile,
                )
            enriched = enrich_attempt(frame, attempt)
            if (
                identify_file(
                    file,
                    max_hash_bytes=settings["max_hash_bytes"],
                    allow_weak_identity=settings["allow_weak_identity"],
                )
                != attempt.identity
            ):
                raise IngestionError("Source identity changed before writing.")
            attempt = transition(
                attempt,
                "PROCESSING",
                "WRITE_INTENT",
                source_records=total,
                parsed_records=total,
                accepted_records=profile.record_count,
                rejected_records=rejected_count,
            )
            self.tracker.write(attempt)
            write_delta_batch(self.spark, enriched, attempt.destination, "append")
            attempt = transition(attempt, "PROCESSING", "BRONZE_COMMITTED")
            self.tracker.write(attempt)
            if rejected_count:
                self.quarantine_store.write(quarantine_frame(rejected, attempt))
            try:
                unchanged = (
                    identify_file(
                        file,
                        max_hash_bytes=settings["max_hash_bytes"],
                        allow_weak_identity=settings["allow_weak_identity"],
                    )
                    == attempt.identity
                )
            except Exception:
                unchanged = False
            if not unchanged:
                raise IngestionError(
                    "Source changed during persistence; investigate before retry.",
                    error_code="SOURCE_CHANGED",
                )
            result = self.reconcile(attempt)
            if result.status != "MATCHED":
                raise IngestionError("Attempt destination counts do not reconcile.")
            attempt = transition(attempt, "PROCESSING", "CONTROLS_COMMITTED")
            self.tracker.write(attempt)
            return attempt
        except Exception as error:
            uncertain = attempt.phase not in {"DISCOVERED", "PREPARED"}
            failed = transition(
                attempt,
                "RECONCILIATION_REQUIRED" if uncertain else "FAILED",
                attempt.phase,
                failure_type="SOURCE_CHANGED"
                if getattr(error, "error_code", None) == "SOURCE_CHANGED"
                else type(error).__name__,
                completed_at=utc_now(),
            )
            try:
                self.tracker.write(failed)
            except Exception:
                raise IngestionError(
                    "Tracker persistence failed; the last durable intent requires recovery.",
                    error_code="RECONCILIATION_REQUIRED",
                ) from None
            if uncertain:
                raise IngestionError(
                    "A write may have committed; explicit recovery is required before retry.",
                    error_code="RECONCILIATION_REQUIRED",
                ) from None
            raise


def type_context(attempt):
    from lakehouse_framework.common import ExecutionContext

    return ExecutionContext(
        "incremental_ingestion",
        "profile",
        environment=attempt.environment,
        run_id=attempt.run_id,
        batch_id=attempt.batch_id,
    )
