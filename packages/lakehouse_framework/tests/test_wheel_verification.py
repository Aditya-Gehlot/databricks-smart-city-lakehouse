"""Real isolated installations: same-version artifacts and notebook import modes."""

import base64
import csv
import hashlib
import importlib.util
import io
import json
import subprocess
import sys
import venv
from pathlib import Path
from zipfile import ZipFile

import pytest

PACKAGE = Path(__file__).resolve().parents[1]
REPOSITORY = PACKAGE.parents[1]
VERIFIER = PACKAGE / "scripts" / "verify_wheel.py"
NOTEBOOK = REPOSITORY / "notebooks" / "demos" / "framework_import_test.py"


def run(python, *arguments, cwd):
    return subprocess.run(
        [str(python), "-I", *map(str, arguments)],
        cwd=cwd,
        text=True,
        capture_output=True,
        check=False,
    )


def write_wheel(wheel, files):
    files = dict(files)
    info = "lakehouse_framework-0.2.0.dev3.dist-info"
    files.pop(f"{info}/RECORD", None)
    record = io.StringIO(newline="")
    writer = csv.writer(record)
    for name, data in files.items():
        digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
        writer.writerow((name, f"sha256={digest}", len(data)))
    writer.writerow((f"{info}/RECORD", "", ""))
    files[f"{info}/RECORD"] = record.getvalue().encode()
    with ZipFile(wheel, "w") as archive:
        for name, data in files.items():
            archive.writestr(name, data)


def make_wheel(directory, marker, *, historical=False):
    """Build distinguishable test artifacts from source without a build backend/network."""
    directory.mkdir()
    files = {
        path.relative_to(PACKAGE / "src").as_posix(): path.read_bytes()
        for path in (PACKAGE / "src").rglob("*.py")
    }
    if historical:
        # Reproduce the historical common-only package layout, independent of new engines.
        files = {
            name: data
            for name, data in files.items()
            if "/common/" in name
            or name == "lakehouse_framework/__init__.py"
            or name.endswith("/__init__.py")
        }
        for name in files:
            if (
                name.endswith("/__init__.py")
                and "/common/" not in name
                and name != "lakehouse_framework/__init__.py"
            ):
                files[name] = b'"""Historical placeholder."""\n'
    files["lakehouse_framework/__init__.py"] += f'\nprint("{marker}")\n'.encode()
    # Establish the intended source independently, before constructing or altering the wheel.
    source = directory / "expected-source"
    source.mkdir()
    (source / "pyproject.toml").write_bytes((PACKAGE / "pyproject.toml").read_bytes())
    for name, data in files.items():
        path = source / "src" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    info = "lakehouse_framework-0.2.0.dev3.dist-info"
    files[f"{info}/METADATA"] = (
        b"Metadata-Version: 2.1\nName: lakehouse-framework\n"
        b"Version: 0.2.0.dev3\nRequires-Python: >=3.11\n"
    )
    files[f"{info}/WHEEL"] = b"Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n"
    wheel = directory / "lakehouse_framework-0.2.0.dev3-py3-none-any.whl"
    write_wheel(wheel, files)
    return wheel


@pytest.fixture(scope="module")
def installed_wheels(tmp_path_factory):
    work = tmp_path_factory.mktemp("wheel-regression")
    first = make_wheel(work / "first", "SYNTHETIC_ARTIFACT_FIRST")
    second = make_wheel(work / "second", "SYNTHETIC_ARTIFACT_SECOND")
    environment = work / "venv"
    venv.EnvBuilder(with_pip=True).create(environment)
    python = environment / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
    installed = run(python, "-m", "pip", "install", "--no-index", "--no-deps", first, cwd=work)
    assert installed.returncode == 0, installed.stderr
    return work, python, first, second


def test_same_version_workflow_verifies_the_selected_artifact(installed_wheels):
    work, python, first, second = installed_wheels
    # Reproduce the old workflow: creating a venv over itself leaves package contents intact.
    venv.EnvBuilder(with_pip=True).create(python.parent.parent)
    skipped = run(python, "-m", "pip", "install", "--no-index", "--no-deps", second, cwd=work)
    assert skipped.returncode == 0, skipped.stderr
    stale = run(python, "-c", "import lakehouse_framework", cwd=work)
    assert "SYNTHETIC_ARTIFACT_FIRST" in stale.stdout
    assert "SYNTHETIC_ARTIFACT_SECOND" not in stale.stdout
    rejected = run(
        python,
        VERIFIER,
        second,
        "--check-installed",
        "--expected-source",
        second.parent / "expected-source",
        cwd=work,
    )
    assert rejected.returncode != 0
    assert "Installed source differs" in rejected.stderr

    # The documented workflow must execute each artifact, including the same-version replacement.
    origins = []
    for wheel, expected, absent in (
        (first, "SYNTHETIC_ARTIFACT_FIRST", "SYNTHETIC_ARTIFACT_SECOND"),
        (second, "SYNTHETIC_ARTIFACT_SECOND", "SYNTHETIC_ARTIFACT_FIRST"),
    ):
        result = run(
            sys.executable,
            VERIFIER,
            wheel,
            "--expected-source",
            wheel.parent / "expected-source",
            cwd=work,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        assert expected in result.stdout
        assert absent not in result.stdout
        report = next(
            json.loads(line) for line in result.stdout.splitlines() if line.startswith('{"version"')
        )
        assert report["version"] == "0.2.0.dev3"
        intended_modules = {
            path.relative_to(PACKAGE / "src").as_posix()
            for path in (PACKAGE / "src" / "lakehouse_framework").rglob("*.py")
        }
        assert report["source_files_matched"] == len(intended_modules)
        assert report["inventory_check"] == "source"
        origins.append(report["imported_from"])
        assert not Path(report["imported_from"]).exists()  # Only its own temporary env is removed.
    assert origins[0] != origins[1]
    assert python.exists()  # The previously existing environment is preserved.


def bootstrap(mode="wheel"):
    return (
        NOTEBOOK.read_text(encoding="utf-8")
        .split("# COMMAND ----------")[1]
        .replace('IMPORT_MODE = "development"', f'IMPORT_MODE = "{mode}"')
    )


def test_strict_notebook_accepts_installed_distribution(installed_wheels):
    work, python, _, _ = installed_wheels
    result = run(python, "-c", bootstrap(), cwd=work)
    assert result.returncode == 0, result.stderr
    assert "Strict installed wheel verification passed" in result.stdout
    assert "Development import" not in result.stdout


def test_configuration_notebook_runs_with_only_the_base_installed_wheel(installed_wheels):
    work, python, _, _ = installed_wheels
    notebook = REPOSITORY / "notebooks/demos/configuration_framework_test.py"
    result = run(python, "-c", notebook.read_text(encoding="utf-8"), cwd=work)
    assert result.returncode == 0, result.stdout + result.stderr
    assert "Strict installed configuration framework verification passed" in result.stdout
    assert "runtime precedence verified" in result.stdout
    assert "Expected configuration validation failure" in result.stdout
    assert "Independent configuration-engine usage passed" in result.stdout


def test_configuration_notebook_rejects_mixed_imports(installed_wheels):
    work, python, _, _ = installed_wheels
    source = (REPOSITORY / "notebooks/demos/configuration_framework_test.py").read_text(
        encoding="utf-8"
    )
    prefix = (
        "import sys, types\n"
        "sys.modules['lakehouse_framework.config.foreign'] = "
        f"types.SimpleNamespace(__file__={str(work / 'outside.py')!r})\n"
    )
    result = run(python, "-c", prefix + source, cwd=work)
    assert result.returncode != 0
    assert "Mixed framework imports detected" in result.stderr


@pytest.mark.parametrize(
    "case, message",
    [
        ("missing", "Wheel mode requires lakehouse-framework"),
        ("wrong_version", "Unexpected framework version"),
        ("source_shadow", "Imported source is outside"),
        ("mixed", "Mixed framework imports"),
    ],
)
def test_strict_notebook_rejects_invalid_imports(installed_wheels, case, message):
    work, python, _, _ = installed_wheels
    source = bootstrap()
    if case == "missing":
        source = (
            "import sys\nsys.path[:] = [p for p in sys.path if 'site-packages' not in p]\n" + source
        )
    elif case == "wrong_version":
        source = source.replace('EXPECTED_VERSION = "0.2.0.dev3"', 'EXPECTED_VERSION = "0.2.0"')
    elif case == "source_shadow":
        source = (
            f"import sys\nsys.path.insert(0, {str(PACKAGE / 'src')!r})\n"
            "import lakehouse_framework\nsys.path.pop(0)\n"
        ) + source
    else:
        source = (
            "import sys, types\n"
            "sys.modules['lakehouse_framework.unrelated'] = "
            f"types.SimpleNamespace(__file__={str(work / 'outside.py')!r})\n"
        ) + source
    result = run(python, "-c", source, cwd=work)
    assert result.returncode != 0
    assert message in result.stderr


def test_notebook_development_mode_uses_source(installed_wheels):
    _, python, _, _ = installed_wheels
    result = run(python, "-c", bootstrap("development"), cwd=REPOSITORY)
    assert result.returncode == 0, result.stderr
    assert "Development import" in result.stdout
    assert "SYNTHETIC_ARTIFACT_FIRST" not in result.stdout


def test_strict_notebook_rejects_editable_installation_metadata(installed_wheels):
    work, python, _, _ = installed_wheels
    source = (
        "import importlib.metadata\n"
        "from pathlib import Path\n"
        "dist = importlib.metadata.distribution('lakehouse-framework')\n"
        "path = Path(dist.locate_file(\n"
        "    'lakehouse_framework-0.2.0.dev3.dist-info/direct_url.json'))\n"
        "original = path.read_bytes()\n"
        'path.write_text(\'{"dir_info": {"editable": true}}\')\n'
        "try:\n"
        f"    exec({bootstrap()!r})\n"
        "finally:\n"
        "    path.write_bytes(original)\n"
    )
    result = run(python, "-c", source, cwd=work)
    assert result.returncode != 0
    assert "Wheel mode rejects editable installs" in result.stderr


def test_strict_notebook_rejects_modified_installed_source(installed_wheels):
    work, python, _, _ = installed_wheels
    source = (
        "import importlib.metadata\n"
        "from pathlib import Path\n"
        "dist = importlib.metadata.distribution('lakehouse-framework')\n"
        "path = Path(dist.locate_file('lakehouse_framework/common/constants.py'))\n"
        "original = path.read_bytes()\n"
        "path.write_bytes(original + b'\\n# synthetic alteration\\n')\n"
        "try:\n"
        f"    exec({bootstrap()!r})\n"
        "finally:\n"
        "    path.write_bytes(original)\n"
    )
    result = run(python, "-c", source, cwd=work)
    assert result.returncode != 0
    assert "Installed source differs from wheel records" in result.stderr


@pytest.fixture
def verifier():
    spec = importlib.util.spec_from_file_location("wheel_verifier", VERIFIER)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("change", ["missing", "unexpected", "modified"])
def test_strict_inventory_rejects_incomplete_extra_or_changed_sources(tmp_path, verifier, change):
    wheel = make_wheel(tmp_path / "inventory", "INVENTORY_ARTIFACT")
    with ZipFile(wheel) as archive:
        files = {name: archive.read(name) for name in archive.namelist()}
    if change == "missing":
        del files["lakehouse_framework/profiling/__init__.py"]
    elif change == "unexpected":
        files["unexpected_package/__init__.py"] = b'"""Not intended for packaging."""\n'
    else:
        files["lakehouse_framework/common/constants.py"] += b"\n# Changed artifact\n"
    write_wheel(wheel, files)  # Valid RECORD: rejection must use independent source evidence.
    expected = "source differs" if change == "modified" else "inventory differs"
    with pytest.raises(RuntimeError, match=expected):
        verifier.check_expected_sources(wheel, wheel.parent / "expected-source")
    result = run(
        sys.executable,
        VERIFIER,
        wheel,
        "--expected-source",
        wheel.parent / "expected-source",
        cwd=tmp_path,
    )
    assert result.returncode != 0
    assert expected in result.stderr


def test_expected_inventory_follows_configured_regular_package_discovery(tmp_path, verifier):
    wheel = make_wheel(tmp_path / "discovery", "DISCOVERY_ARTIFACT")
    project = wheel.parent / "expected-source"
    for name in (
        "unrelated/__init__.py",
        "lakehouse_framework/no_parent/nested/__init__.py",
        "lakehouse_framework/dotted.name/__init__.py",
        "lakehouse_framework/config/excluded/__init__.py",
    ):
        path = project / "src" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("", encoding="utf-8")
    (project / "src" / "unpackaged.py").write_text("", encoding="utf-8")
    configuration = project / "pyproject.toml"
    configuration.write_text(
        configuration.read_text(encoding="utf-8").replace(
            "namespaces = false",
            'namespaces = false\nexclude = ["lakehouse_framework.config.excluded"]',
        ),
        encoding="utf-8",
    )
    verifier.check_expected_sources(wheel, project)


def test_unsupported_expected_source_discovery_fails_explicitly(tmp_path, verifier):
    wheel = make_wheel(tmp_path / "unsupported", "UNSUPPORTED_ARTIFACT")
    project = wheel.parent / "expected-source"
    configuration = project / "pyproject.toml"
    configuration.write_text(
        configuration.read_text(encoding="utf-8").replace(
            "namespaces = false", "namespaces = true"
        ),
        encoding="utf-8",
    )
    with pytest.raises(RuntimeError, match="supported single-root"):
        verifier.check_expected_sources(wheel, project)


def test_historical_inventory_uses_its_own_independent_source(tmp_path, verifier):
    wheel = make_wheel(tmp_path / "historical", "HISTORICAL_ARTIFACT", historical=True)
    project = wheel.parent / "expected-source"
    with pytest.raises(RuntimeError, match="inventory differs"):
        verifier.check_expected_sources(wheel, PACKAGE)
    result = run(sys.executable, VERIFIER, wheel, "--expected-source", project, cwd=tmp_path)
    assert result.returncode == 0, result.stdout + result.stderr
    report = next(
        json.loads(line) for line in result.stdout.splitlines() if line.startswith('{"version"')
    )
    assert report["inventory_check"] == "source"
    assert report["source_files_matched"] == len(verifier.expected_sources(project))
    assert report["configuration_smoke"] is False


def test_integrity_only_is_an_explicitly_labelled_mode(installed_wheels):
    work, python, first, _ = installed_wheels
    result = run(python, VERIFIER, first, "--check-installed", "--integrity-only", cwd=work)
    assert result.returncode == 0, result.stdout + result.stderr
    report = next(
        json.loads(line) for line in result.stdout.splitlines() if line.startswith('{"version"')
    )
    assert report["inventory_check"] == "artifact_only"
    assert report["expected_source"] is None


def test_verifier_still_detects_modified_installed_sources(installed_wheels):
    work, python, first, _ = installed_wheels
    source = (
        "import importlib.metadata, runpy\nfrom pathlib import Path\n"
        "dist = importlib.metadata.distribution('lakehouse-framework')\n"
        "path = Path(dist.locate_file('lakehouse_framework/common/constants.py'))\n"
        "original = path.read_bytes()\n"
        "path.write_bytes(original + b'\\n# Changed installation\\n')\n"
        "try:\n"
        f"    verify = runpy.run_path({str(VERIFIER)!r})['check_installed']\n"
        f"    verify(Path({str(first)!r}), '0.2.0.dev3', "
        f"expected_source=Path({str(first.parent / 'expected-source')!r}))\n"
        "finally:\n    path.write_bytes(original)\n"
    )
    result = run(python, "-c", source, cwd=work)
    assert result.returncode != 0
    assert "Installed source differs from the selected wheel" in result.stderr
