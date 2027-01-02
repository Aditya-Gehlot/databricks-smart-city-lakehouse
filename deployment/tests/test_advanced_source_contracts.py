"""Project contracts remain separate from the reusable framework."""

import json
from pathlib import Path

from lakehouse_framework.config import validate_configuration
from lakehouse_framework.ingestion.rest import RestPolicy

ROOT = Path(__file__).resolve().parents[2]


def test_official_source_contracts_are_bounded_and_do_not_request_personal_addresses():
    contract = json.loads(
        (ROOT / "projects/smart_city/configs/advanced_sources.json").read_text()
    )
    api = validate_configuration(contract["service_requests"])
    policy = RestPolicy(**api.source.options)
    assert policy.max_records == 5000 and policy.page_size == 1000
    assert api.source.url == "https://data.cityofnewyork.us/resource/erm2-nwe9.json"
    selected = set(policy.query["$select"].split(","))
    assert selected == {
        "unique_key",
        "created_date",
        "closed_date",
        "agency",
        "complaint_type",
        "borough",
        "status",
    }
    assert "unique_key" in policy.query["$order"]
    assert contract["taxi"]["sample_records"] == 20000
    assert contract["taxi"]["max_download_bytes"] < 100 * 1024 * 1024
    assert {"PULocationID", "DOLocationID"} <= set(contract["taxi"]["columns"])
    assert contract["taxi_zones"]["columns"] == [
        "LocationID",
        "Borough",
        "Zone",
        "service_zone",
    ]
