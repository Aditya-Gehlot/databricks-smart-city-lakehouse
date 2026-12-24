# Smart City configuration templates

These are project-owned examples, not connections to provisioned infrastructure.
`example_catalog`, Volume paths, tables, secret addresses and the `.invalid` API
endpoint must be replaced for a future deployment. No dataset is fetched and no
table is created by loading these files. The production template is disabled.

Load `base.json` and one dataset file, merge them in that order, then pass the
result to `ConfigurationManager.load` with an explicit environment and the three
environment override files. Dataset fragments are deliberately incomplete alone.
The environment templates change execution parameters only; they do not reroute
the placeholder source and destination addresses. Supply environment-specific
addresses explicitly before connecting any later ingestion engine. There is no
variable interpolation or automatic catalog substitution.

See [configuration contracts and usage](../../../docs/configuration_framework.md).
