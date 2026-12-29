"""Combine real local/Spark and successful remote integration coverage.

Run against the same committed module inventory. Remote data must come from the
strict-wheel acceptance notebook, not a simulation. Existing coverage policy is
loaded unchanged from the framework pyproject.toml.
"""

import argparse
import hashlib
import json
from pathlib import Path

from coverage import Coverage, CoverageData

ROOT = Path(__file__).resolve().parents[1]


def canonical_module(filename):
    normalized = filename.replace("\\", "/")
    if "/src/lakehouse_framework/" in normalized:
        return (
            "lakehouse_framework/" + normalized.split("/src/lakehouse_framework/", 1)[1]
        )
    if normalized.startswith("lakehouse_framework/"):
        return normalized
    raise ValueError("Coverage path is outside the framework inventory")


def combine(local_data, runtime_result, manifest, output):
    if runtime_result.get("status") != "passed":
        raise ValueError("Successful actual runtime evidence is required")
    if runtime_result["wheel_sha256"] != manifest["wheel"]["sha256"]:
        raise ValueError("Runtime wheel differs from the verified manifest")
    inventory = manifest["source_sha256"]
    sources = {}
    for module, checksum in inventory.items():
        path = ROOT / "packages/lakehouse_framework/src" / module
        if (
            hashlib.sha256(path.read_bytes().replace(b"\r\n", b"\n")).hexdigest()
            != checksum
        ):
            raise ValueError(
                "Working source differs from committed runtime source: " + module
            )
        sources[module] = str(path.relative_to(ROOT))
    arcs = {path: set() for path in sources.values()}
    for filename in local_data:
        data = CoverageData(basename=str(Path(filename).resolve()))
        data.read()
        if not data.has_arcs():
            raise ValueError("Local coverage must record actual branch arcs")
        for filename in data.measured_files():
            module = canonical_module(filename)
            if module not in sources:
                raise ValueError("Local coverage module is outside the manifest")
            arcs[sources[module]].update(tuple(v) for v in data.arcs(filename) or [])
    for module, value in runtime_result["coverage"].items():
        if module not in sources:
            raise ValueError("Remote coverage module is outside the manifest")
        arcs[sources[module]].update(tuple(v) for v in value["arcs"] or [])
    coverage = Coverage(
        config_file=str(ROOT / "packages/lakehouse_framework/pyproject.toml"),
        data_file=str(output.resolve()),
    )
    coverage.get_data().add_arcs({key: sorted(value) for key, value in arcs.items()})
    coverage.save()
    coverage.json_report(outfile=str(output.with_suffix(".json")))
    percentage = coverage.report()
    minimum = coverage.config.fail_under
    if percentage < minimum:
        raise ValueError(
            f"Combined coverage {percentage:.2f}% is below existing policy {minimum}%"
        )
    print(
        f"Verified local + actual Databricks branch coverage: {percentage:.2f}% >= {minimum}%"
    )
    return percentage


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-data", action="append", required=True)
    parser.add_argument("--runtime-result", type=Path, required=True)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    combine(
        args.local_data,
        json.loads(args.runtime_result.read_text()),
        json.loads(args.manifest.read_text()),
        args.output,
    )


if __name__ == "__main__":
    main()
