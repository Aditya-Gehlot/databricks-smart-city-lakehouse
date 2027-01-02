"""Initial mobility and service-request dimensional models; no citywide estimates.

Source timestamps are NYC local wall time. Date/hour groupings retain that wall
time; duration calculations convert both endpoints to America/New_York instants.
Only genuine Silver inputs belong here. Synthetic SCD fixtures are independent.
"""

from lakehouse_framework.modeling.aggregation import Aggregate, aggregate
from lakehouse_framework.modeling.dimensions import dimension
from lakehouse_framework.modeling.enrichment import EnrichmentConfig, enrich
from lakehouse_framework.modeling.facts import fact
from lakehouse_framework.modeling.metrics import Ratio, derive_ratios


def build_models(taxi, requests, zones):
    from pyspark.sql import functions as F

    def duration(end, start):
        return (
            F.unix_micros(F.to_utc_timestamp(F.col(end), "America/New_York"))
            - F.unix_micros(F.to_utc_timestamp(F.col(start), "America/New_York"))
        ) / F.lit(3600000000.0)

    taxi = (
        taxi.withColumn("trip_date", F.to_date("pickup_at"))
        .withColumn("pickup_hour", F.hour("pickup_at"))
        .withColumn("trip_duration_minutes", duration("dropoff_at", "pickup_at") * 60)
        .withColumn(
            "taxi_trip_key",
            F.sha2(
                F.to_json(F.struct("source_object_sha256", "source_record_ordinal")),
                256,
            ),
        )
    )
    requests = requests.withColumn("request_date", F.to_date("created_at"))
    closed = F.upper(F.col("status")) == "CLOSED"
    eligible = (
        closed
        & F.col("closed_at").isNotNull()
        & (F.col("closed_at") >= F.col("created_at"))
    )
    requests = (
        requests.withColumn("closed_requests", F.when(closed, 1).otherwise(0))
        .withColumn("open_requests", F.when(closed, 0).otherwise(1))
        .withColumn("eligible_closed_requests", F.when(eligible, 1).otherwise(0))
        .withColumn(
            "resolution_hours", F.when(eligible, duration("closed_at", "created_at"))
        )
    )
    dates = (
        taxi.select(F.col("trip_date").alias("calendar_date"))
        .unionByName(requests.select(F.col("request_date").alias("calendar_date")))
        .distinct()
        .withColumn("year", F.year("calendar_date"))
        .withColumn("month", F.month("calendar_date"))
        .withColumn("day", F.dayofmonth("calendar_date"))
    )
    date_dim = dimension(
        dates, ["calendar_date"], ["year", "month", "day"], surrogate_key="date_key"
    )
    zone_dim = dimension(
        zones,
        ["location_id"],
        ["borough", "zone", "service_zone"],
        surrogate_key="taxi_zone_key",
    )
    agency_dim = dimension(requests, ["agency"], surrogate_key="agency_key")
    complaint_dim = dimension(
        requests, ["complaint_type"], surrogate_key="complaint_key"
    )
    taxi = enrich(
        taxi,
        date_dim,
        EnrichmentConfig(
            {"trip_date": "calendar_date"},
            {"date_key": "date_key"},
            "date_matched",
            "error",
        ),
    )
    for role in ("pickup", "dropoff"):
        taxi = enrich(
            taxi,
            zone_dim,
            EnrichmentConfig(
                {role + "_location_id": "location_id"},
                {
                    "taxi_zone_key": role + "_zone_key",
                    "zone": role + "_zone",
                    "borough": role + "_borough",
                },
                role + "_zone_matched",
            ),
        )
    requests = enrich(
        requests,
        date_dim,
        EnrichmentConfig(
            {"request_date": "calendar_date"},
            {"date_key": "date_key"},
            "date_matched",
            "error",
        ),
    )
    requests = enrich(
        requests,
        agency_dim,
        EnrichmentConfig(
            {"agency": "agency"},
            {"agency_key": "agency_key"},
            "agency_matched",
            "error",
        ),
    )
    requests = enrich(
        requests,
        complaint_dim,
        EnrichmentConfig(
            {"complaint_type": "complaint_type"},
            {"complaint_key": "complaint_key"},
            "complaint_matched",
            "error",
        ),
    )
    taxi_fact = fact(taxi, ["taxi_trip_key"])
    request_fact = fact(requests, ["unique_key"])

    def mobility(frame, groups):
        return aggregate(
            frame,
            groups,
            [
                Aggregate("trip_count", "count_rows"),
                Aggregate("total_fare_revenue", "sum", "fare_amount"),
                Aggregate("average_fare", "avg", "fare_amount"),
                Aggregate("average_trip_distance", "avg", "trip_distance"),
                Aggregate(
                    "average_trip_duration_minutes", "avg", "trip_duration_minutes"
                ),
            ],
        )

    def services(groups):
        summary = aggregate(
            request_fact,
            groups,
            [
                Aggregate("request_count", "count_rows"),
                Aggregate("closed_requests", "sum", "closed_requests"),
                Aggregate("open_requests", "sum", "open_requests"),
                Aggregate(
                    "eligible_closed_requests", "sum", "eligible_closed_requests"
                ),
                Aggregate("average_resolution_hours", "avg", "resolution_hours"),
            ],
        )
        return derive_ratios(
            summary,
            [Ratio("closure_rate_percentage", "closed_requests", "request_count", 100)],
        )

    roles = taxi_fact.select(
        F.col("pickup_location_id").alias("location_id"),
        F.lit("pickup").alias("location_role"),
        "fare_amount",
        "trip_distance",
        "trip_duration_minutes",
    ).unionByName(
        taxi_fact.select(
            F.col("dropoff_location_id").alias("location_id"),
            F.lit("dropoff").alias("location_role"),
            "fare_amount",
            "trip_distance",
            "trip_duration_minutes",
        )
    )
    return {
        "dim_date": (date_dim, ["calendar_date"]),
        "dim_taxi_zone": (zone_dim, ["location_id"]),
        "dim_service_agency": (agency_dim, ["agency"]),
        "dim_complaint_type": (complaint_dim, ["complaint_type"]),
        "fact_taxi_trip": (taxi_fact, ["taxi_trip_key"]),
        "fact_311_service_request": (request_fact, ["unique_key"]),
        "mobility_hourly": (
            mobility(taxi_fact, ["trip_date", "pickup_hour"]),
            ["trip_date", "pickup_hour"],
        ),
        "mobility_daily": (mobility(taxi_fact, ["trip_date"]), ["trip_date"]),
        "mobility_zone_summary": (
            mobility(roles, ["location_id", "location_role"]),
            ["location_id", "location_role"],
        ),
        "service_requests_daily": (
            services(["request_date", "borough"]),
            ["request_date", "borough"],
        ),
        "service_requests_by_agency": (services(["agency"]), ["agency"]),
        "service_request_resolution_summary": (
            services(["agency", "complaint_type"]),
            ["agency", "complaint_type"],
        ),
    }


def refresh_models(writer, taxi, requests, zones, context):
    return {
        name: writer.refresh(name, frame, grain=grain, context=context)
        for name, (frame, grain) in build_models(taxi, requests, zones).items()
    }
