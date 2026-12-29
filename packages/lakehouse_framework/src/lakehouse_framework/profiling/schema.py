"""Lazy Spark file reading and schema inspection; no session is created here."""

import json
from dataclasses import asdict, dataclass
from typing import Any

from lakehouse_framework.common.exceptions import IngestionError, ValidationError
from lakehouse_framework.config import SourceConfig
from lakehouse_framework.ingestion.discovery import SUPPORTED_FORMATS, DiscoveredFile


@dataclass(frozen=True)
class SchemaInspection:
    mode: str
    columns: tuple[dict, ...]
    schema_json: str

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass(frozen=True)
class SourceRead:
    dataframe: Any
    schema_mode: str

    def inspect(self) -> SchemaInspection:
        return inspect_schema(self.dataframe, mode=self.schema_mode)


def inspect_schema(dataframe, *, mode: str = "provided") -> SchemaInspection:
    if mode not in {"provided", "explicit", "inferred", "strings", "stored"}:
        raise ValidationError("Unsupported schema inspection mode.")
    schema = dataframe.schema
    return SchemaInspection(
        mode=mode,
        columns=tuple(
            {
                "name": field.name,
                "data_type": field.dataType.simpleString(),
                "nullable": field.nullable,
                "metadata": json.loads(json.dumps(field.metadata)),
            }
            for field in schema.fields
        ),
        schema_json=schema.json(),
    )


def read_source(
    spark,
    source: SourceConfig,
    *,
    files: tuple[DiscoveredFile, ...] | None = None,
    schema=None,
) -> SourceRead:
    """Read selected files; CSV defaults to strings unless inference is explicit.

    JSON defaults to JSON Lines; use multiLine=true for multiline JSON. Explicit
    schemas bypass inference. Reader options are scalar values from SourceConfig.
    """
    if not isinstance(source, SourceConfig) or source.type != "file":
        raise ValidationError("Schema reading requires a file SourceConfig.")
    if source.format not in SUPPORTED_FORMATS:
        raise ValidationError("Schema reading supports CSV, JSON and Parquet only.")
    if any(
        not key
        or key.casefold() == "path"
        or value is None
        or not isinstance(value, (str, int, float, bool))
        for key, value in source.options.items()
    ):
        raise ValidationError("Reader options must be scalar and cannot override the source path.")
    options = {key.casefold(): value for key, value in source.options.items()}
    if len(options) != len(source.options):
        raise ValidationError("Reader option names must be unique ignoring case.")
    if source.format == "csv":
        options.setdefault("inferschema", False)
    if source.format in {"csv", "json"}:
        options.setdefault("mode", "FAILFAST")
    if files is None:
        paths = [source.path]
    else:
        if not files or any(file.format != source.format for file in files):
            raise ValidationError("Selected files must be non-empty and match the source format.")
        paths = [file.path for file in files]
    inferred_csv = str(options.get("inferschema", False)).lower() == "true"
    mode = (
        "explicit"
        if schema is not None
        else (
            "stored"
            if source.format == "parquet"
            else ("strings" if source.format == "csv" and not inferred_csv else "inferred")
        )
    )
    try:
        reader = spark.read.format(source.format).options(**options)
        if schema is not None:
            reader = reader.schema(schema)
        dataframe = reader.load(paths)
    except Exception:
        raise IngestionError("Source reading failed; inspect secured Spark logs.") from None
    return SourceRead(dataframe, mode)
