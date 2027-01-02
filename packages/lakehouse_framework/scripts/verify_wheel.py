"""Verify one selected wheel in a fresh temporary environment, using only stdlib.

Run with the development Python: python scripts/verify_wheel.py PATH_TO_WHEEL.
By default, compare inventory and bytes against this package's source project.
Use --expected-source PACKAGE_PROJECT for historical source, or explicitly select
--integrity-only to omit source completeness/correspondence checks.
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
import tomllib
import venv
from fnmatch import fnmatchcase
from pathlib import Path
from zipfile import ZipFile

DEFAULT_SOURCE = Path(__file__).resolve().parents[1]


def expected_sources(project: Path) -> dict[str, bytes]:
    """Follow this project's explicit regular-package discovery, independently of the wheel."""
    project = project.resolve(strict=True)
    with (project / "pyproject.toml").open("rb") as stream:
        settings = tomllib.load(stream)["tool"]["setuptools"]
    finder = settings["packages"]["find"]
    locations = finder["where"]
    if (
        finder.get("namespaces") is not False
        or len(locations) != 1
        or settings.get("package-dir") != {"": locations[0]}
        or settings.get("py-modules")
    ):
        raise RuntimeError(
            "Expected source requires the supported single-root regular-package layout."
        )
    source = (project / locations[0]).resolve(strict=True)
    include = finder.get("include", ["*"])
    exclude = finder.get("exclude", [])
    result = {}
    for initializer in source.rglob("__init__.py"):
        parts = initializer.parent.relative_to(source).parts
        if not parts or any("." in part for part in parts):
            continue
        if not all(
            (source.joinpath(*parts[:depth]) / "__init__.py").is_file()
            for depth in range(1, len(parts) + 1)
        ):
            continue
        name = ".".join(parts)
        if not any(fnmatchcase(name, pattern) for pattern in include) or any(
            fnmatchcase(name, pattern) for pattern in exclude
        ):
            continue
        for module in initializer.parent.glob("*.py"):
            if module.is_file():
                result[module.relative_to(source).as_posix()] = module.read_bytes()
    if not result:
        raise RuntimeError("Expected source contains no intended Python modules.")
    return result


def check_expected_sources(wheel: Path, project: Path | None) -> None:
    """Reject missing/extra modules and source changes before installing the artifact."""
    if project is None:
        return
    expected = expected_sources(project)
    with ZipFile(wheel) as archive:
        names = [name for name in archive.namelist() if name.endswith(".py")]
        if len(names) != len(set(names)) or set(names) != expected.keys():
            raise RuntimeError("Wheel Python module inventory differs from expected source.")
        for name, content in expected.items():
            if archive.read(name) != content:
                raise RuntimeError(f"Wheel source differs from expected source: {name}")


def check_installed(
    wheel: Path, expected_version: str, *, expected_source: Path | None = DEFAULT_SOURCE
) -> None:
    """Executed only by the fresh interpreter, outside the checkout, with -I."""
    check_expected_sources(wheel, expected_source)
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
        sources = {name for name in archive.namelist() if name.endswith(".py")}
        installed_sources = {
            str(name).replace("\\", "/")
            for name in distribution.files or ()
            if str(name).endswith(".py")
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
    configuration_available = "lakehouse_framework/config/manager.py" in sources
    if configuration_available:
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
            raise RuntimeError(
                "Base wheel verification must not install the optional YAML dependency."
            )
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
                "inventory_check": "source" if expected_source is not None else "artifact_only",
                "expected_source": str(expected_source) if expected_source is not None else None,
                "configuration_smoke": configuration_available,
                "wheel": str(wheel),
                "status": "passed",
            }
        )
    )


def verify_wheel(
    wheel: Path, expected_version: str, *, expected_source: Path | None = DEFAULT_SOURCE
) -> None:
    wheel = wheel.resolve(strict=True)
    if expected_source is not None:
        expected_source = expected_source.resolve(strict=True)
    check_expected_sources(wheel, expected_source)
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
                *(
                    ["--integrity-only"]
                    if expected_source is None
                    else ["--expected-source", str(expected_source)]
                ),
            ],
            cwd=work,
            check=True,
        )
        subprocess.run([str(python), "-I", "-m", "pip", "check"], cwd=work, check=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--expected-version", default="0.2.0.dev7")
    parser.add_argument("--check-installed", action="store_true", help=argparse.SUPPRESS)
    inventory = parser.add_mutually_exclusive_group()
    inventory.add_argument(
        "--expected-source", type=Path, help="Package project containing pyproject.toml and source"
    )
    inventory.add_argument(
        "--integrity-only", action="store_true", help="Skip independent source completeness checks"
    )
    args = parser.parse_args()
    expected_source = None if args.integrity_only else (args.expected_source or DEFAULT_SOURCE)
    if args.check_installed:
        check_installed(args.wheel, args.expected_version, expected_source=expected_source)
    else:
        verify_wheel(args.wheel, args.expected_version, expected_source=expected_source)


if __name__ == "__main__":
    main()
