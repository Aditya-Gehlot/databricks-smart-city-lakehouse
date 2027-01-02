"""Small labeled synthetic model tests; these are never runtime business inputs."""

import pytest

pytest.importorskip("pyspark")

from projects.smart_city.gold.models import build_models

pytest_plugins = ["test_spark_milestone"]


def test_project_model_grains_and_independently_known_kpis(spark):
    taxi = spark.sql("""SELECT source_record_ordinal, 'fixture_only' AS source_object_sha256,
        CAST('2025-01-01 01:00:00' AS TIMESTAMP) AS pickup_at,
        CAST('2025-01-01 01:30:00' AS TIMESTAMP) AS dropoff_at,
        1 AS pickup_location_id, 2 AS dropoff_location_id, fare_amount, 3D AS trip_distance
        FROM VALUES (1,10D),(2,20D) AS t(source_record_ordinal,fare_amount)""")
    requests = spark.sql("""SELECT unique_key, status, 'TEST' AS agency, 'FIXTURE' AS complaint_type,
        'TEST_BOROUGH' AS borough, CAST('2025-01-01 01:00:00' AS TIMESTAMP) AS created_at,
        CAST(closed AS TIMESTAMP) AS closed_at
        FROM VALUES ('1','Closed','2025-01-01 03:00:00'),('2','Open',NULL) AS t(unique_key,status,closed)""")
    zones = spark.sql(
        "SELECT * FROM VALUES (1,'B','Z1','S'),(2,'B','Z2','S') AS t(location_id,borough,zone,service_zone)"
    )
    models = build_models(taxi, requests, zones)
    assert len(models) == 12
    assert models["fact_taxi_trip"][0].count() == 2
    mobility = models["mobility_daily"][0].first()
    assert mobility.trip_count == 2 and mobility.total_fare_revenue == 30
    assert mobility.average_fare == 15 and mobility.average_trip_duration_minutes == 30
    services = models["service_requests_by_agency"][0].first()
    assert (
        services.request_count == 2
        and services.closed_requests == services.open_requests == 1
    )
    assert (
        services.closure_rate_percentage == 50
        and services.average_resolution_hours == 2
    )
    assert sum(r.trip_count for r in models["mobility_zone_summary"][0].collect()) == 4
