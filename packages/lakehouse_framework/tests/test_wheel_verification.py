"""Real isolated installations: same-version artifacts and notebook import modes."""

import base64
import csv
import hashlib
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


def make_wheel(directory, marker):
    """Build distinguishable test artifacts from source without a build backend/network."""
    directory.mkdir()
    files = {
        path.relative_to(PACKAGE / "src").as_posix(): path.read_bytes()
        for path in (PACKAGE / "src").rglob("*.py")
    }
    files["lakehouse_framework/__init__.py"] += f'\nprint("{marker}")\n'.encode()
    info = "lakehouse_framework-0.1.0.dist-info"
    files[f"{info}/METADATA"] = (
        b"Metadata-Version: 2.1\nName: lakehouse-framework\n"
        b"Version: 0.1.0\nRequires-Python: >=3.11\n"
    )
    files[f"{info}/WHEEL"] = b"Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n"
    record = io.StringIO(newline="")
    writer = csv.writer(record)
    for name, data in files.items():
        digest = base64.urlsafe_b64encode(hashlib.sha256(data).digest()).rstrip(b"=").decode()
        writer.writerow((name, f"sha256={digest}", len(data)))
    writer.writerow((f"{info}/RECORD", "", ""))
    files[f"{info}/RECORD"] = record.getvalue().encode()
    wheel = directory / "lakehouse_framework-0.1.0-py3-none-any.whl"
    with ZipFile(wheel, "w") as archive:
        for name, data in files.items():
            archive.writestr(name, data)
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
    rejected = run(python, VERIFIER, second, "--check-installed", cwd=work)
    assert rejected.returncode != 0
    assert "Installed source differs" in rejected.stderr

    # The documented workflow must execute each artifact, including the same-version replacement.
    origins = []
    for wheel, expected, absent in (
        (first, "SYNTHETIC_ARTIFACT_FIRST", "SYNTHETIC_ARTIFACT_SECOND"),
        (second, "SYNTHETIC_ARTIFACT_SECOND", "SYNTHETIC_ARTIFACT_FIRST"),
    ):
        result = run(sys.executable, VERIFIER, wheel, cwd=work)
        assert result.returncode == 0, result.stdout + result.stderr
        assert expected in result.stdout
        assert absent not in result.stdout
        report = next(
            json.loads(line) for line in result.stdout.splitlines() if line.startswith('{"version"')
        )
        assert report["version"] == "0.1.0"
        intended_modules = {
            path.relative_to(PACKAGE / "src").as_posix()
            for path in (PACKAGE / "src" / "lakehouse_framework").rglob("*.py")
        }
        assert report["source_files_matched"] == len(intended_modules)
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
        source = source.replace('EXPECTED_VERSION = "0.1.0"', 'EXPECTED_VERSION = "0.2.0"')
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
        "path = Path(dist.locate_file('lakehouse_framework-0.1.0.dist-info/direct_url.json'))\n"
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
