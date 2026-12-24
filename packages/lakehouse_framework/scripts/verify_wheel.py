"""Verify one selected wheel in a fresh temporary environment, using only stdlib.

Run with the development Python: python scripts/verify_wheel.py PATH_TO_WHEEL.
No existing environment is changed. The temporary environment is removed on exit.
"""

import argparse
import importlib
import importlib.metadata
import importlib.util
import json
import subprocess
import sys
import tempfile
import venv
from pathlib import Path
from zipfile import ZipFile


def check_installed(wheel: Path, expected_version: str) -> None:
    """Executed only by the fresh interpreter, outside the checkout, with -I."""
    import lakehouse_framework
    from lakehouse_framework.common import ExecutionContext, normalize_column_name

    distribution = importlib.metadata.distribution("lakehouse-framework")
    if (
        distribution.version != expected_version
        or lakehouse_framework.__version__ != expected_version
    ):
        raise RuntimeError("Installed distribution/module version differs from expected version.")
    origin = Path(lakehouse_framework.__file__).resolve()
    if not origin.is_relative_to(Path(sys.prefix).resolve()):
        raise RuntimeError("Framework import is outside the clean environment.")
    direct_url = json.loads(distribution.read_text("direct_url.json") or "{}")
    if direct_url.get("dir_info", {}).get("editable"):
        raise RuntimeError("Editable installations cannot verify a wheel.")

    with ZipFile(wheel) as archive:
        sources = {
            name
            for name in archive.namelist()
            if name.startswith("lakehouse_framework/") and name.endswith(".py")
        }
        installed_sources = {
            str(name).replace("\\", "/")
            for name in distribution.files or ()
            if str(name).replace("\\", "/").startswith("lakehouse_framework/")
            and str(name).endswith(".py")
        }
        if not sources or sources != installed_sources:
            raise RuntimeError("Installed module inventory differs from the selected wheel.")
        for name in sorted(sources):
            installed_path = Path(distribution.locate_file(name)).resolve()
            if not installed_path.is_relative_to(Path(sys.prefix).resolve()):
                raise RuntimeError("Distribution source is outside the clean environment.")
            if installed_path.read_bytes() != archive.read(name):
                raise RuntimeError(f"Installed source differs from the selected wheel: {name}")
            module_name = name.removesuffix(".py").replace("/", ".").removesuffix(".__init__")
            module = importlib.import_module(module_name)
            if Path(module.__file__).resolve() != installed_path:
                raise RuntimeError(f"Import does not belong to the installed distribution: {name}")

    if importlib.util.find_spec("pyspark") or importlib.util.find_spec("pytest"):
        raise RuntimeError(
            "The verification environment contains unexpected development dependencies."
        )
    if normalize_column_name("Record ID") != "record_id":
        raise RuntimeError("Installed helper smoke test failed.")
    context = ExecutionContext("wheel_check", "validation", metadata={"token": b"SYNTHETIC"})
    if context.to_dict()["metadata"] != {"token": "[REDACTED]"}:
        raise RuntimeError("Installed metadata smoke test failed.")
    from lakehouse_framework.common.exceptions import ConfigurationError
    from lakehouse_framework.config import ConfigurationLoader, ConfigurationManager

    configuration = ConfigurationManager().load(
        {
            "name": "independent_inventory",
            "source": {"type": "file", "path": "/tmp/records.csv", "format": "csv"},
            "destination": {"table": "example.raw.records"},
        },
        environment="test",
    )
    if configuration.environment.name != "test":
        raise RuntimeError("Installed configuration smoke test failed.")
    if importlib.util.find_spec("yaml") is not None:
        raise RuntimeError("Base wheel verification must not install the optional YAML dependency.")
    with tempfile.TemporaryDirectory(prefix="lakehouse-yaml-absence-") as directory:
        yaml_path = Path(directory) / "config.yaml"
        yaml_path.write_text("count: 1", encoding="utf-8")
        try:
            ConfigurationLoader().load(yaml_path)
        except ConfigurationError as error:
            if "[yaml]" not in str(error):
                raise
        else:
            raise RuntimeError("Missing optional YAML dependency should be reported.")
    print(
        json.dumps(
            {
                "version": distribution.version,
                "imported_from": str(origin),
                "source_files_matched": len(sources),
                "wheel": str(wheel),
                "status": "passed",
            }
        )
    )


def verify_wheel(wheel: Path, expected_version: str) -> None:
    wheel = wheel.resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="lakehouse-wheel-check-") as directory:
        work = Path(directory)
        environment = work / "venv"
        venv.EnvBuilder(with_pip=True).create(environment)
        python = environment / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
        subprocess.run(
            [str(python), "-I", "-m", "pip", "install", "--no-index", "--no-deps", str(wheel)],
            cwd=work,
            check=True,
        )
        subprocess.run(
            [
                str(python),
                "-I",
                str(Path(__file__).resolve()),
                str(wheel),
                "--expected-version",
                expected_version,
                "--check-installed",
            ],
            cwd=work,
            check=True,
        )
        subprocess.run([str(python), "-I", "-m", "pip", "check"], cwd=work, check=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--expected-version", default="0.1.0")
    parser.add_argument("--check-installed", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    if args.check_installed:
        check_installed(args.wheel, args.expected_version)
    else:
        verify_wheel(args.wheel, args.expected_version)


if __name__ == "__main__":
    main()
