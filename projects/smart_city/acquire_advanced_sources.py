"""Acquire bounded genuine inputs locally for immutable Volume upload.

Run with a Python environment containing the framework and optional pyarrow.
Raw inputs remain under ignored .databricks. No API credentials are required.
Acquisition here is explicitly local, not a Serverless network execution claim.
"""

import argparse
import csv
import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path
from urllib.request import Request, urlopen

from lakehouse_framework.common import ExecutionContext
from lakehouse_framework.config import validate_configuration
from lakehouse_framework.ingestion.rest import RestAcquisition

ROOT = Path(__file__).resolve().parents[2]
CONTRACT = ROOT / "projects/smart_city/configs/advanced_sources.json"


def checksum(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def download(url, path, maximum):
    """Stream with an absolute byte cap; a partial download is never accepted."""
    if path.exists():
        raise ValueError(
            "Use a fresh acquisition directory; existing inputs are preserved."
        )
    with urlopen(
        Request(url, headers={"User-Agent": "smart-city-research"}), timeout=90
    ) as response:
        declared = response.headers.get("Content-Length")
        if declared and int(declared) > maximum:
            raise ValueError("Official object exceeds the configured download cap.")
        total = 0
        with path.open("xb") as stream:
            while chunk := response.read(1024 * 1024):
                total += len(chunk)
                if total > maximum:
                    raise ValueError(
                        "Official response exceeded the configured byte cap."
                    )
                stream.write(chunk)
        if declared and total != int(declared):
            raise ValueError("Official response was truncated.")
    return total


def acquire(output):
    import pyarrow as pa
    import pyarrow.parquet as pq

    settings = json.loads(CONTRACT.read_text())
    output.mkdir(parents=True, exist_ok=False)
    retrieved_at = datetime.now(UTC).isoformat()
    artifacts, sources = [], {}

    def artifact(path, destination):
        artifacts.append(
            {
                "source": path.relative_to(ROOT).as_posix(),
                "destination": destination,
                "sha256": checksum(path),
                "size_bytes": path.stat().st_size,
            }
        )

    cfg = validate_configuration(settings["service_requests"])
    landing = RestAcquisition().acquire(
        cfg,
        ExecutionContext("advanced_sources", "local_rest_acquisition"),
        output / "api",
    )
    all_rows = []
    for index, item in enumerate(landing.files):
        path = Path(item["path"])
        artifact(path, f"landing/service_requests/page-{index:04d}.json")
        all_rows.extend(json.loads(line) for line in path.read_text().splitlines())
    if len(all_rows) != 5000 or len({r["unique_key"] for r in all_rows}) != len(
        all_rows
    ):
        raise ValueError(
            "NYC 311 bounded selection did not satisfy its count/key contract."
        )
    sources["service_requests"] = {
        "source_url": cfg.source.url,
        "query": cfg.source.options["query"],
        "record_count": landing.record_count,
        "schema": {
            key: "string (source JSON, nullable)"
            for key in cfg.source.options["query"]["$select"].split(",")
        },
        "date_range": [
            min(r["created_date"] for r in all_rows),
            max(r["created_date"] for r in all_rows),
        ],
        "selection": "First 5000 January 2025 requests ordered by created_date then unique_key; bounded legacy SODA GET offset pages",
        "coverage": "5000 selected requests; not the full month or citywide population",
        "acquisition_location": "authorized_local_deployment_environment",
    }

    taxi = settings["taxi"]
    raw = output / "yellow_tripdata_2025-01.parquet"
    downloaded = download(taxi["url"], raw, taxi["max_download_bytes"])
    source_sha = checksum(raw)
    parquet = pq.ParquetFile(raw)
    missing = set(taxi["columns"]) - set(parquet.schema_arrow.names)
    if missing:
        raise ValueError(
            "Official TLC schema no longer satisfies its configured contract."
        )
    batch = next(
        parquet.iter_batches(batch_size=taxi["sample_records"], columns=taxi["columns"])
    )
    table = pa.Table.from_batches([batch])
    table = table.append_column(
        "source_record_ordinal", pa.array(range(table.num_rows), pa.int64())
    )
    table = table.append_column(
        "source_object_sha256", pa.array([source_sha] * table.num_rows)
    )
    sample = output / "taxi_sample.parquet"
    pq.write_table(table, sample, compression="snappy")
    artifact(sample, "landing/taxi/taxi_sample.parquet")
    times = table["tpep_pickup_datetime"].to_pylist()
    sources["taxi"] = {
        "source_url": taxi["url"],
        "publisher": taxi["publisher"],
        "source_object_sha256": source_sha,
        "download_bytes": downloaded,
        "source_object_records": parquet.metadata.num_rows,
        "record_count": table.num_rows,
        "schema": str(table.schema),
        "date_range": [
            str(min(t for t in times if t)),
            str(max(t for t in times if t)),
        ],
        "selection": taxi["selection"],
        "technical_identity": taxi["identity"],
        "coverage": "Nonrandom physical prefix; observed timestamps can extend outside nominal publication month",
        "acquisition_location": "authorized_local_deployment_environment",
    }
    zones = settings["taxi_zones"]
    path = output / "taxi_zone_lookup.csv"
    download(zones["url"], path, zones["max_download_bytes"])
    with path.open(newline="", encoding="utf-8-sig") as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames != zones["columns"]:
            raise ValueError("Official taxi zone schema changed.")
        rows = list(reader)
    if len({r["LocationID"] for r in rows}) != len(rows):
        raise ValueError("Official taxi zone keys are not unique.")
    artifact(path, "landing/taxi_zones/taxi_zone_lookup.csv")
    sources["taxi_zones"] = {
        "source_url": zones["url"],
        "publisher": zones["publisher"],
        "record_count": len(rows),
        "schema": zones["columns"],
        "selection": zones["selection"],
        "coverage": "complete published lookup",
    }
    manifest = {
        "classification": settings["classification"],
        "retrieved_at": retrieved_at,
        "usage_information": settings["usage_information"],
        "sources": sources,
        "artifacts": artifacts,
    }
    (output / "source_manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    target = (ROOT / args.output).resolve()
    if not target.is_relative_to((ROOT / ".databricks/advanced-data").resolve()):
        raise ValueError("Acquisition output must be below .databricks/advanced-data.")
    manifest = acquire(target)
    print(
        json.dumps(
            {
                "manifest": str(target / "source_manifest.json"),
                "records": {
                    k: v["record_count"] for k, v in manifest["sources"].items()
                },
            }
        )
    )
