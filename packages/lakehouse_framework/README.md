# Lakehouse Framework

A reusable, Spark-independent Python foundation for Databricks components.
Requires Python 3.11 or newer and has no third-party runtime dependencies.
The version is defined only in `src/lakehouse_framework/__init__.py`.

Implemented: exceptions, string enums, syntax validators, IDs, UTC timestamps,
column normalization, safe diagnostics, JSON conversion, execution context and
configuration loading, merging, models, environment selection and validation.
Ingestion, quality, transformations and other engines are future work.

Metadata snapshots support read-only mappings and mutable Enum payloads. Diagnostic
masking follows nested Enum values but remains key-based, not free-text scrubbing.
Source validation rejects glob syntax and checks Unity Catalog Volume object names.

`lakehouse_framework.config` works without Spark or a Databricks connection.
JSON and mapping inputs need no additional dependencies. YAML uses the optional
`[yaml]` extra (`PyYAML>=6.0.2,<7`); `[dev]` includes it for the complete test suite.
Configuration references secrets without retrieving them. Step 1.5 is locally
verified and awaits manual Databricks runtime acceptance.

From this directory:

```powershell
python -m pip install -e ".[dev]"
python -m pytest --cov --cov-branch --cov-report=term-missing
python -m ruff check .
python -m build --wheel
python -I scripts/verify_wheel.py dist/lakehouse_framework-0.1.0-py3-none-any.whl
```

Use a virtual environment for development. Install the resulting wheel without
the `dev` extra on Databricks. See the repository's `docs/` directory for complete
PowerShell setup, API contracts, examples and Databricks verification steps.
See [configuration framework documentation](../../docs/configuration_framework.md)
for independent Python and Databricks usage.
