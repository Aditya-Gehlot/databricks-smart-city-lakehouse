# Synthetic profiling fixtures

These files are invented four-row examples, not NYC source extracts. Taxi has one
duplicate and one missing passenger count. NYC 311 has one duplicate, one missing
borough and two missing resolution times. The JSON file is JSON Lines. The genuine
Parquet fixture contains the same four taxi rows and was generated with PyArrow;
PyArrow is not a runtime or test dependency because the fixture is retained here.

Use these for discovery, schema and profiling checks. Loading the configuration
does not fetch NYC data or ingest records into Bronze. The integrated notebook
copies these fixtures into a unique directory in an existing Unity Catalog Volume.

## Public sample and failure fixture

The `public/` directory is separate: `nyc_311_public_sample.json` contains four
genuine public records retrieved from NYC Open Data, selecting only unique key,
agency, complaint type and borough. Its adjacent provenance JSON records the
exact source query, retrieval time and conversion to JSON Lines. No values were
invented. These records must not be labeled synthetic.

`acceptance/malformed.json` is intentionally invalid synthetic input for controlled
failure testing; it is not a usable source dataset. The Bronze acceptance notebook
uploads all fixtures to an immutable artifact directory and keeps genuine and
synthetic data in separate dedicated development tables.
