# Smart City Silver

Dataset-owned JSON configurations are in `../configs/datasets/*_silver.json`.
They use the shared configuration precedence and typed quality/transformation
contracts. `pipeline.run_silver` loads and registers one configuration before
calling the injected reusable Silver pipeline.

The actual acceptance notebook is
`notebooks/demos/quality_silver_acceptance.py`. It overrides configured source and
destination names with fresh development tables and uses the existing automated
deployment workflow. Its three inputs are synthetic taxi, synthetic 311 and the
previously verified genuine NYC 311 public sample, clearly distinguished in results.

See [the Silver contract](../../../docs/silver_pipeline.md) for schemas, keys,
quality assumptions, repeat semantics, lineage and remaining Phase 6 scope.
