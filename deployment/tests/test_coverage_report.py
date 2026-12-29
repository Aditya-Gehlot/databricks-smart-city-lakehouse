"""Coverage provenance guards and unchanged minimum policy."""

import hashlib
from pathlib import Path

import pytest

from deployment.coverage_report import canonical_module, combine


@pytest.mark.parametrize(
    "value",
    [
        "D:/repo/packages/lakehouse_framework/src/lakehouse_framework/quality/engine.py",
        "D:\\repo\\packages\\lakehouse_framework\\src\\lakehouse_framework\\quality\\engine.py",
        "lakehouse_framework/quality/engine.py",
    ],
)
def test_canonical_coverage_paths(value):
    assert canonical_module(value) == "lakehouse_framework/quality/engine.py"


def test_outside_coverage_sources_are_rejected():
    with pytest.raises(ValueError, match="outside"):
        canonical_module("/unrelated/some_file.py")


def test_runtime_provenance_requires_success_and_matching_wheel(tmp_path):
    for result, message in [
        ({"status": "failed"}, "Successful"),
        ({"status": "passed", "wheel_sha256": "wrong"}, "differs"),
    ]:
        with pytest.raises(ValueError, match=message):
            combine(
                [], result, {"wheel": {"sha256": "expected"}}, tmp_path / "coverage"
            )


def test_modified_source_is_rejected_before_combination(tmp_path, monkeypatch):
    import deployment.coverage_report as module

    monkeypatch.setattr(module, "ROOT", tmp_path)
    path = tmp_path / "packages/lakehouse_framework/src/lakehouse_framework/__init__.py"
    path.parent.mkdir(parents=True)
    path.write_text("modified = True\n")
    manifest = {
        "wheel": {"sha256": "wheel"},
        "source_sha256": {
            "lakehouse_framework/__init__.py": hashlib.sha256(
                b"original = True\n"
            ).hexdigest()
        },
    }
    with pytest.raises(ValueError, match="Working source differs"):
        combine(
            [],
            {"status": "passed", "wheel_sha256": "wheel"},
            manifest,
            tmp_path / "coverage",
        )


def test_existing_framework_coverage_policy_is_still_ninety():
    import tomllib

    path = (
        Path(__file__).resolve().parents[2]
        / "packages/lakehouse_framework/pyproject.toml"
    )
    assert (
        tomllib.loads(path.read_text())["tool"]["coverage"]["report"]["fail_under"]
        == 90
    )


def test_combination_preserves_measured_lines_with_relative_paths(
    tmp_path, monkeypatch
):
    import runpy

    from coverage import Coverage

    import deployment.coverage_report as module

    monkeypatch.setattr(module, "ROOT", tmp_path)
    monkeypatch.chdir(tmp_path)
    project = tmp_path / "packages/lakehouse_framework"
    source = project / "src/lakehouse_framework/__init__.py"
    source.parent.mkdir(parents=True)
    content = b"answer = 42\n"
    source.write_bytes(content)
    config = project / "pyproject.toml"
    config.write_text(
        "[tool.coverage.run]\nrelative_files = true\n"
        "[tool.coverage.report]\nfail_under = 90\n"
    )
    data = tmp_path / "local-coverage"
    measured = Coverage(config_file=str(config), data_file=str(data), branch=True)
    measured.start()
    runpy.run_path(str(source))
    measured.stop()
    measured.save()
    manifest = {
        "wheel": {"sha256": "synthetic-unit-fixture"},
        "source_sha256": {
            "lakehouse_framework/__init__.py": hashlib.sha256(content).hexdigest()
        },
    }
    synthetic_contract = {
        "status": "passed",
        "wheel_sha256": "synthetic-unit-fixture",
        "coverage": {},
    }
    assert combine([data], synthetic_contract, manifest, tmp_path / "combined") == 100
