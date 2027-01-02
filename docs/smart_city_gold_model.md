# Genuine-sample Smart City Gold model and KPI dictionary

## Architecture

```mermaid
flowchart LR
    A[Official NYC 311 GET API] --> L[Bounded local acquisition and provenance]
    B[Official TLC January 2025 Parquet] --> L
    C[Official complete taxi-zone CSV] --> L
    L --> U[Immutable checksummed Unity Catalog Volume landing]
    U --> R[Configuration and dataset registry]
    R --> D[Discovery, schema inspection and profiles]
    D --> BR[Tracked incremental Bronze Delta]
    BR --> CP[Completed-attempt Silver checkpoints]
    CP --> Q[Canonical transformations and native quality rules]
    Q --> QU[Managed quarantine and immutable rejection evidence]
    Q --> SI[Business-key Silver MERGE]
    SI --> EN[Unique reference and dimension enrichment]
    EN --> DF[Four dimensions and two facts]
    DF --> GM[Six owned Gold snapshot marts]
    GM --> KPI[Sample-specific KPI queries]
    CP --> AU[Correlated audit and operation journal]
    Q --> AU
    GM --> AU
    AU --> RE[Read-only reconciliation and proven finalization recovery]
    FX[Separate synthetic inventory fixtures] --> SCD[SCD 1 and 2 acceptance tables]
```

The primary business inputs contain only genuine official observations. Controlled
synthetic inventory/SCD/failure fixtures never feed these marts. Source-specific
code lives under `projects/smart_city`; generic engines live in the framework wheel.

## Sources and selection

| Source | Actual bounded acquisition | Selection and contract |
| --- | ---: | --- |
| [NYC 311 Service Requests](https://data.cityofnewyork.us/resource/erm2-nwe9.json) | 5,000 | First January 2025 requests ordered by created_date then unique_key; seven selected fields, no addresses/contact details |
| [Official TLC taxi object](https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2025-01.parquet) | 20,000 | First physical rows of the 3,475,226-row January 2025 file; bounded 59,158,238-byte download, not a random sample or the full month |
| [Official taxi-zone lookup](https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv) | 265 | Complete published lookup with LocationID, Borough, Zone and service_zone |

The taxi sample pickup range is 2024-12-31 20:47:55 through 2025-01-01 04:06:53.
The 311 creation range is 2025-01-01 00:00:12 through 10:59:47. These small,
nonrandom populations cannot establish citywide/monthly demand or performance.
Publisher fields can change; acquisition validates current required columns.
The [TLC publisher](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
describes provider-submitted records and their limitations. The manifest links
[NYC Open Data usage information](https://www.nyc.gov/opendata/get-started/what-is-open-data-);
no additional license or accuracy guarantee is invented.

`source_manifest.json` records exact retrieval timestamp, URLs/query, classification,
record counts, source schema, selection/coverage, local acquisition location and
each uploaded file SHA-256. The full downloaded taxi-object SHA is
`9af277e4c0d3f9deb30644da822981e1e7df6af58313170fd3aa8a474485488a`.
Raw downloads are ignored and never committed. The runtime report records actual
Bronze/Silver/Gold counts, including any quality exclusions.

## Canonical Silver fields and quality population

Taxi: vendor_id (int), pickup_at/dropoff_at (timestamp), passenger_count (bigint),
trip_distance/fare_amount/total_amount (double), pickup_location_id/dropoff_location_id
(int), payment_type (bigint), source_record_ordinal (bigint), source_object_sha256
(string). The publisher has no trip ID. The documented technical identity is the
downloaded object SHA plus zero-based physical source ordinal; Gold hashes that
pair as `taxi_trip_key`. It identifies an observation in this source snapshot,
not the same real-world trip across republished/reordered objects.

Taxi quality requires nonnull technical identity, times, locations, fare and
distance; nonnegative fare/distance; and dropoff >= pickup. Negative fare/refund
records remain in Bronze/quarantine and are excluded from this analytical cohort.
Do not interpret the cohort fare sum as the publisher's complete financial total.

311: unique_key, agency, complaint_type, borough, status (strings), created_at and
closed_at (timestamps). Key/created/agency/category/borough/status are required.
Closed-before-created is a warning, retained in Silver but excluded from resolution
duration eligibility. Null closure time remains allowed. Taxi zones use location_id
(int), borough/zone/service_zone (strings), with required key/borough/zone.
Each Silver table also retains original `_lh_*` ingestion lineage and `_sl_*`
operation, policy, correction and record-version metadata. Exact runtime schemas
are retained in machine-readable evidence.

## Model grains and keys

| Model | Grain | Key/relationship |
| --- | --- | --- |
| dim_date | One observed pickup/request calendar date | calendar_date; stable date_key; year/month/day |
| dim_taxi_zone | One official LocationID | location_id; stable taxi_zone_key |
| dim_service_agency | One observed 311 agency code | agency; stable agency_key |
| dim_complaint_type | One observed complaint label | complaint_type; stable complaint_key |
| fact_taxi_trip | One selected source-object/physical-ordinal pair | taxi_trip_key; pickup date and pickup/drop-off zone lookups |
| fact_311_service_request | One unique_key | natural request key; creation date, agency and complaint keys |
| mobility_hourly | One pickup date/hour | Source local NYC wall-clock period |
| mobility_daily | One pickup date | Source local NYC calendar date |
| mobility_zone_summary | One LocationID/location_role pair | pickup and dropoff are separate populations |
| service_requests_daily | One creation date/borough | Source-provided borough; no taxi-zone mapping |
| service_requests_by_agency | One agency | Selected request population |
| service_request_resolution_summary | One agency/complaint_type pair | Includes request/closure counts and eligible durations |

Reference joins require unique nonnull zone keys and preserve taxi cardinality.
Unmatched taxi zones remain visible through match flags and null lookup attributes.
The 311 geography is its actual source borough; it is never guessed from taxi zones.

## Metric formulas and null semantics

| Metric | Definition |
| --- | --- |
| trip_count | COUNT(*) over quality-accepted taxi Silver observations |
| total_fare_revenue | SUM(fare_amount); base fare only, excluding separate tips/taxes/fees |
| average_fare | AVG(fare_amount) over the same accepted trip population |
| average_trip_distance | AVG(trip_distance), publisher miles |
| average_trip_duration_minutes | AVG((dropoff UTC instant - pickup UTC instant)/60 seconds) |
| Pickup/dropoff volume | Trip count grouped independently by the corresponding official location key |
| Hourly/daily demand | Accepted trip count by pickup local hour/date; not extrapolated |
| request_count | COUNT(*) over accepted genuine 311 requests |
| closed_requests | SUM(status uppercased equals CLOSED) |
| open_requests | SUM(status uppercased differs from CLOSED); includes all nonclosed workflow statuses |
| eligible_closed_requests | Closed requests with nonnull closed_at >= created_at |
| average_resolution_hours | AVG((closed UTC instant - created UTC instant)/3600 seconds), eligible closed requests only |
| closure_rate_percentage | 100 * closed_requests / request_count for that selected group/population |

This project interprets timezone-free source timestamps as NYC local wall time.
[Socrata floating timestamps](https://dev.socrata.com/docs/datatypes/floating_timestamp.html)
do not carry offsets; publisher-local interpretation is an explicit project policy.
Periods preserve that wall time; duration endpoints use America/New_York conversion,
including applicable DST offsets. Ambiguous repeated local times cannot be uniquely
resolved from a timezone-free source alone. The
[official TLC dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)
confirms the pickup/dropoff location keys, meter fare meaning and distance in miles.
Group averages exclude null measures, and zero/null ratio denominators yield null.
A group without eligible closed requests has null average duration. Closure rate
is not a prospective completion probability, SLA or citywide service score.
There is no trustworthy SLA contract in this scope, so no SLA compliance is reported.
Pickup and dropoff role counts each equal the trip population; summing both roles
counts each trip twice by design.

Gold refresh validates grains and replaces only ownership-marked tables in the
unique development prefix. Repeats must match both row counts and aggregate row
fingerprints. Runtime acceptance reconciles counts/fare sums, weighted averages,
eligible durations and closure formulas against independently calculated Silver
totals, retaining representative query outputs. Each model refresh is atomic;
the complete model set requires orchestration and has no cross-table transaction.

See [reusable API contracts](advanced_pipeline_contracts.md),
[SCD and modeling examples](scd_modeling.md), the deployment README and the
actual runtime verification report for artifact paths, jobs, tables and results.
