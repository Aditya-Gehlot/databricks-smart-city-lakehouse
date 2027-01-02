"""Atomic per-table refresh of explicitly owned analytical development tables.

No cross-table transaction is implied. A rerun deterministically refreshes each
model. Ownership and a mandatory namespace prefix protect unrelated objects.
"""

import re

from lakehouse_framework.common.exceptions import ConfigurationError, StorageError
from lakehouse_framework.common.helpers import generate_run_id
from lakehouse_framework.common.validators import validate_table_identifier
from lakehouse_framework.modeling.dimensions import validate_grain
from lakehouse_framework.monitoring.audit import AuditExecution
from lakehouse_framework.monitoring.delta import _quoted_table
from lakehouse_framework.storage.merge import quoted


class GoldWriter:
    def __init__(self, spark, *, table_prefix, owner, audit_sink):
        validate_table_identifier(table_prefix + "model")
        if not table_prefix.endswith("_") or not re.fullmatch(r"[a-zA-Z0-9_-]{8,100}", owner):
            raise ConfigurationError(
                "Gold refresh requires an explicit scoped namespace and owner."
            )
        self.spark, self.prefix, self.owner, self.audit_sink = (
            spark,
            table_prefix,
            owner,
            audit_sink,
        )

    def refresh(self, name, frame, *, grain, context):
        if not re.fullmatch(r"[a-z][a-z0-9_]*", name):
            raise ConfigurationError("Gold model names must be simple lowercase identifiers.")
        table = self.prefix + name
        destination = _quoted_table(table)
        validate_grain(frame, grain)
        audit = AuditExecution(context, name, self.audit_sink)
        audit.start()
        view = "lh_gold_" + generate_run_id().replace("-", "")
        try:
            frame.createTempView(view)
            if not self.spark.catalog.tableExists(table):
                self.spark.sql(
                    f"CREATE TABLE {destination} USING DELTA TBLPROPERTIES "
                    f"('lakehouse.model_owner'='{self.owner}') "
                    f"AS SELECT * FROM {quoted(view)} WHERE false"
                )
            properties = self.spark.sql(
                f"SHOW TBLPROPERTIES {destination} ('lakehouse.model_owner')"
            ).collect()
            if len(properties) != 1 or properties[0]["value"] != self.owner:
                raise StorageError("Gold destination ownership differs; existing table preserved.")
            if [(f.name, f.dataType) for f in self.spark.table(table).schema] != [
                (f.name, f.dataType) for f in frame.schema
            ]:
                raise StorageError("Gold schema changed; explicit migration is required.")
            self.spark.sql(f"INSERT OVERWRITE TABLE {destination} SELECT * FROM {quoted(view)}")
            count = self.spark.table(table).count()
            audit.complete(count)
            return {"table": table, "records": count, "grain": list(grain)}
        except Exception as error:
            audit.fail(error)
            raise
        finally:
            self.spark.catalog.dropTempView(view)
