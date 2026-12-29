"""Native Spark predicates. Null policy and actions are applied by the engine."""

from lakehouse_framework.common.exceptions import ConfigurationError


def qcol(name):
    from pyspark.sql import functions as F

    return F.col("`" + name.replace("`", "``") + "`")


def build_builtin(dataframe, rule, references):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    names = (rule.column,) if rule.column is not None else rule.columns
    if any(name not in dataframe.columns for name in names):
        raise ConfigurationError("Quality rule references a missing column.")
    parameters = rule.parameters
    column = qcol(names[0])
    kind = dataframe.schema[names[0]].dataType.typeName()
    if rule.type == "not_null":
        valid = column.isNotNull()
        if kind == "string" and not parameters.get("allow_blank", False):
            valid = valid & (F.length(F.trim(column)) > 0)
    elif rule.type == "type":
        target = parameters["data_type"]
        if parameters.get("strict_schema", False):
            expected = (
                dataframe.select(column.try_cast(target).alias("value")).schema["value"].dataType
            )
            valid = F.lit(dataframe.schema[names[0]].dataType == expected)
        else:
            valid = column.try_cast(target).isNotNull()
    elif rule.type in {"range", "length"}:
        if rule.type == "length" and kind != "string":
            raise ConfigurationError("Length rule requires a string column.")
        if rule.type == "range" and kind not in {
            "byte",
            "short",
            "integer",
            "long",
            "float",
            "double",
            "decimal",
        }:
            raise ConfigurationError("Range rule requires a numeric column; cast explicitly first.")
        value = F.length(column) if rule.type == "length" else column
        valid = F.lit(True)
        inclusive = parameters.get("inclusive", True)
        if "minimum" in parameters:
            valid = valid & (
                value >= parameters["minimum"] if inclusive else value > parameters["minimum"]
            )
        if "maximum" in parameters:
            valid = valid & (
                value <= parameters["maximum"] if inclusive else value < parameters["maximum"]
            )
        if kind in {"float", "double"}:
            valid = valid & ~F.isnan(column) & (F.abs(column) != float("inf"))
    elif rule.type == "regex":
        if kind != "string":
            raise ConfigurationError("Regex rule requires a string column.")
        valid = column.rlike(parameters["pattern"])
    elif rule.type == "allowed_values":
        valid = column.isin(parameters["values"])
    elif rule.type in {"date", "timestamp"}:
        if kind in {"date", "timestamp", "timestamp_ntz"}:
            valid = column.isNotNull()
        elif kind == "string":
            pattern = parameters.get(
                "format", "yyyy-MM-dd" if rule.type == "date" else "yyyy-MM-dd HH:mm:ss"
            )
            valid = F.try_to_timestamp(column, F.lit(pattern)).isNotNull()
        else:
            raise ConfigurationError("Datetime validation requires string/date/timestamp input.")
    elif rule.type in {"unique", "composite_unique"}:
        valid = F.count(F.lit(1)).over(Window.partitionBy(*[qcol(n) for n in names])) == 1
    elif rule.type == "compare":
        other = parameters["other_column"]
        if other not in dataframe.columns:
            raise ConfigurationError("Comparison rule references a missing column.")
        right = qcol(other)
        valid = {
            "eq": column == right,
            "ne": column != right,
            "gt": column > right,
            "ge": column >= right,
            "lt": column < right,
            "le": column <= right,
        }[parameters["operator"]]
    elif rule.type == "reference":
        reference = references.get(parameters["reference_dataset"])
        reference_column = parameters["reference_column"]
        if reference is None or reference_column not in reference.columns:
            raise ConfigurationError("Configured reference dataset/column was not supplied.")
        if reference.schema[reference_column].dataType != dataframe.schema[names[0]].dataType:
            raise ConfigurationError("Reference keys must have the same Spark type.")
        key, marker = "_dq_ref_key_" + rule.name, "_dq_ref_ok_" + rule.name
        reference = (
            reference.select(qcol(reference_column).alias(key))
            .filter(qcol(key).isNotNull())
            .dropDuplicates([key])
            .withColumn(marker, F.lit(True))
        )
        dataframe = dataframe.join(reference, column == qcol(key), "left").drop(key)
        valid = qcol(marker).isNotNull()
    else:
        raise ConfigurationError("Unsupported built-in quality rule.")
    return dataframe, valid
