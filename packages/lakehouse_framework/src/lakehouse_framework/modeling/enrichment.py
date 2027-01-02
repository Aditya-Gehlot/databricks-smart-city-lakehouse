"""Cardinality-preserving left enrichment against a unique, nonnull reference."""

from dataclasses import dataclass

from lakehouse_framework.common.exceptions import ConfigurationError, ValidationError
from lakehouse_framework.quality.rules import qcol
from lakehouse_framework.storage.merge import quoted


@dataclass(frozen=True, repr=False)
class EnrichmentConfig:
    keys: dict
    columns: dict
    match_column: str = "_reference_matched"
    unmatched: str = "keep"
    null_keys: str = "keep"

    def __post_init__(self):
        for name in ("keys", "columns"):
            mapping = getattr(self, name)
            if (
                not isinstance(mapping, dict)
                or not mapping
                or any(not isinstance(v, str) or not v for pair in mapping.items() for v in pair)
            ):
                raise ConfigurationError("Enrichment requires nonempty name mappings.")
            object.__setattr__(self, name, dict(mapping))
        names = [*self.columns.values(), self.match_column]
        if (
            any(not isinstance(n, str) or not n for n in names)
            or len({n.casefold() for n in names}) != len(names)
            or len(set(self.keys.values())) != len(self.keys)
            or self.unmatched not in {"keep", "error"}
            or self.null_keys not in {"keep", "error"}
        ):
            raise ConfigurationError("Enrichment aliases or policies are invalid.")


def enrich(frame, reference, configuration):
    from pyspark.sql import functions as F

    cfg = configuration
    if (
        frame.isStreaming
        or reference.isStreaming
        or not set(cfg.keys) <= set(frame.columns)
        or not (set(cfg.keys.values()) | set(cfg.columns)) <= set(reference.columns)
    ):
        raise ConfigurationError("Enrichment requires batch input and existing configured fields.")
    if {n.casefold() for n in [*cfg.columns.values(), cfg.match_column]} & {
        n.casefold() for n in frame.columns
    }:
        raise ConfigurationError("Enrichment aliases collide with source columns.")
    source_null, reference_null, condition = F.lit(False), F.lit(False), F.lit(True)
    for source_key, reference_key in cfg.keys.items():
        if frame.schema[source_key].dataType != reference.schema[reference_key].dataType:
            raise ConfigurationError("Enrichment key types must match explicitly.")
        source_null = source_null | qcol(source_key).isNull()
        reference_null = reference_null | qcol(reference_key).isNull()
        condition = condition & (
            F.col("s." + quoted(source_key)) == F.col("r." + quoted(reference_key))
        )
    if reference.filter(reference_null).limit(1).count() or (
        reference.groupBy(*cfg.keys.values()).count().filter("count > 1").limit(1).count()
    ):
        raise ValidationError("Reference keys must be unique and nonnull; enrichment was blocked.")
    if cfg.null_keys == "error" and frame.filter(source_null).limit(1).count():
        raise ValidationError("Source contains null enrichment keys.")
    first_key = next(iter(cfg.keys.values()))
    output = (
        frame.alias("s")
        .join(reference.alias("r"), condition, "left")
        .select(
            "s.*",
            *[F.col("r." + quoted(name)).alias(alias) for name, alias in cfg.columns.items()],
            F.col("r." + quoted(first_key)).isNotNull().alias(cfg.match_column),
        )
    )
    if cfg.unmatched == "error" and output.filter(~qcol(cfg.match_column)).limit(1).count():
        raise ValidationError("Unmatched enrichment keys violate the configured policy.")
    return output
