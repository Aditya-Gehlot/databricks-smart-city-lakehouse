"""Offline contracts for deployment isolation, immutability and runtime evidence."""

import io
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from databricks.sdk.errors import NotFound

from deployment.deploy import (
    ROOT,
    Deployment,
    acquire_state_lock,
    digest,
    local_artifact,
    read_settings,
    safe_relative,
    scrub,
)
from deployment.notebooks import acceptance_notebook, git_notebook


@pytest.fixture
def settings():
    return read_settings(ROOT / "deployment/smartcity-dev.json")


@pytest.fixture
def deployment(settings, tmp_path):
    client = Mock()
    client.config.host = settings["host"]
    return Deployment(settings, tmp_path / "state.json", client)


@pytest.mark.parametrize(
    "value", ["../outside", "/absolute", "C:/windows", "a\\b", "a/../b", ""]
)
def test_unsafe_paths_rejected(value):
    with pytest.raises(ValueError):
        safe_relative(value)


@pytest.mark.parametrize(
    "key,value",
    [
        ("catalog", "production"),
        ("profile", "DEFAULT"),
        ("host", "https://other.cloud.databricks.com"),
        ("volume_subdirectory", "../escape"),
        ("workspace_root", "/Shared"),
    ],
)
def test_target_boundaries(settings, tmp_path, key, value):
    settings[key] = value
    path = tmp_path / "settings.json"
    path.write_text(json.dumps(settings))
    with pytest.raises(ValueError):
        read_settings(path)


def test_changed_settings_require_new_state(deployment, tmp_path):
    deployment.save()
    changed = dict(deployment.cfg, package_version="0.2.0")
    with pytest.raises(ValueError):
        Deployment(changed, deployment.state_path)


def test_publish_verified_build_preserves_bytes_and_refuses_replacement(
    deployment, tmp_path, monkeypatch
):
    import deployment.deploy as module

    monkeypatch.setattr(module, "ROOT", tmp_path)
    output = tmp_path / "fresh"
    output.mkdir()
    name, content = "framework.whl", b"verified-wheel-bytes"
    (output / name).write_bytes(content)
    manifest = {
        "approved_commit": deployment.cfg["approved_commit"],
        "package_version": deployment.cfg["package_version"],
        "wheel": {"filename": name, "sha256": digest(content)},
    }
    (output / "artifact_manifest.json").write_text(json.dumps(manifest))
    deployment.state.update(
        fresh_build=str(output),
        fresh_build_verification={"status": "passed", "wheel_sha256": digest(content)},
    )
    deployment.publish_build()
    published = tmp_path / deployment.cfg["artifact_directory"]
    assert (published / name).read_bytes() == content
    with pytest.raises(FileExistsError):
        deployment.publish_build()
    (output / name).write_bytes(b"changed")
    with pytest.raises(ValueError, match="provenance"):
        deployment.publish_build()
    assert (published / name).read_bytes() == content


def test_authenticated_host_checked(deployment):
    deployment._client.config.host = "https://other.cloud.databricks.com"
    with pytest.raises(ValueError):
        deployment.probe()
    deployment._client.current_user.me.assert_not_called()


def test_existing_identical_artifact_is_reused(deployment):
    deployment.client.files.download.side_effect = [
        SimpleNamespace(contents=io.BytesIO(b"approved")),
        SimpleNamespace(contents=io.BytesIO(b"approved")),
    ]
    deployment.put(deployment.remote_root + "/wheel.whl", b"approved")
    deployment.client.files.upload.assert_not_called()


def test_historical_collision_never_overwritten(deployment):
    deployment.client.files.download.return_value = SimpleNamespace(
        contents=io.BytesIO(b"historical")
    )
    with pytest.raises(ValueError, match="Historical artifact collision"):
        deployment.put(deployment.remote_root + "/wheel.whl", b"new")
    deployment.client.files.upload.assert_not_called()


def test_new_upload_disables_overwrite_and_checks_readback(deployment):
    deployment.client.files.download.side_effect = [
        NotFound("missing"),
        SimpleNamespace(contents=io.BytesIO(b"new")),
    ]
    deployment.put(deployment.remote_root + "/wheel.whl", b"new")
    assert deployment.client.files.upload.call_args.kwargs == {"overwrite": False}


def test_corrupt_readback_fails(deployment):
    deployment.client.files.download.side_effect = [
        NotFound("missing"),
        SimpleNamespace(contents=io.BytesIO(b"bad")),
    ]
    with pytest.raises(ValueError, match="checksum"):
        deployment.put(deployment.remote_root + "/wheel.whl", b"new")


def test_outside_volume_rejected(deployment):
    with pytest.raises(ValueError):
        deployment.put("/Volumes/other/config/artifacts/a.whl", b"new")
    deployment.client.files.download.assert_not_called()


def test_serverless_job_serial_unscheduled(deployment):
    deployment.state["notebooks"] = {
        name: {"path": deployment.workspace_root + "/" + name}
        for name in ("configuration", "foundation", "acceptance", "git_connection")
    }
    deployment.state["artifacts"] = {
        "framework.whl": {"remote": deployment.remote_root + "/framework.whl"}
    }
    payload = deployment.job_payload()
    assert payload["max_concurrent_runs"] == 1
    assert (
        not {"schedule", "continuous", "trigger", "triggers", "job_clusters"}
        & payload.keys()
    )
    for index, task in enumerate(payload["tasks"]):
        assert not {"new_cluster", "existing_cluster_id", "libraries"} & task.keys()
        assert task["max_retries"] == 0
        assert task["environment_key"] == "verification"
        if index:
            assert task["depends_on"] == [
                {"task_key": payload["tasks"][index - 1]["task_key"]}
            ]
    assert payload["environments"][0]["spec"]["environment_version"] == "2"


def test_pending_run_never_verified(deployment):
    deployment.state["artifacts"] = {}
    deployment.state["run_id"] = 123
    deployment.client.jobs.get_run.return_value = SimpleNamespace(
        run_id=123,
        run_page_url="https://example/run/123",
        state=SimpleNamespace(as_dict=lambda: {"life_cycle_state": "RUNNING"}),
        tasks=[],
    )
    with pytest.raises(ValueError, match="not successful"):
        deployment.verify()
    assert "deployment_verification" not in deployment.state


def test_success_requires_all_structured_task_results(deployment):
    deployment.state.update(
        artifacts={}, run_id=123, notebooks={"acceptance": {"path": "unused"}}
    )
    deployment.client.jobs.get_run.return_value = SimpleNamespace(
        run_id=123,
        run_page_url="url",
        state=SimpleNamespace(as_dict=lambda: {"result_state": "SUCCESS"}),
        tasks=[],
    )
    with pytest.raises(ValueError, match="Missing successful"):
        deployment.verify()


def test_generated_notebooks_compile_and_preserve_git_changes(settings):
    acceptance = acceptance_notebook(settings, {})
    git = git_notebook(settings, "# Databricks notebook source\n")
    compile(acceptance, "acceptance", "exec")
    compile(git, "git", "exec")
    assert '"status", "--porcelain"' in git
    assert '"merge", "--ff-only"' in git
    assert '"reset"' not in git
    assert '"clean"' not in git.split("def git_command", 1)[-1].split("try:", 1)[0]
    assert '"blocked_existing_changes_preserved"' in git
    assert "origin.read_bytes() == source" in acceptance


@pytest.mark.parametrize(
    "kind", ["bronze", "incremental", "quality_silver", "advanced_analytics"]
)
def test_milestone_deployment_uses_independent_notebook(deployment, kind):
    deployment.cfg["verification_kind"] = kind
    deployment.state["artifacts"] = {
        "wheel.whl": {
            "remote_verified": True,
            "remote": deployment.remote_root + "/wheel.whl",
            "sha256": digest(b"fixture"),
        }
    }

    def source(path):
        if path.endswith("framework_import_test.py"):
            return b'IMPORT_MODE = "development"\n'
        if path.endswith(kind + "_acceptance.py"):
            return b'# Databricks notebook source\nimport json\npayload=json.loads("__DEPLOYMENT_JSON__")\n'
        return b"# Databricks notebook source\n"

    deployment.blob = source
    deployment.notebooks()
    assert set(deployment.state["notebooks"]) == {kind + "_integration"}
    assert deployment.client.workspace.import_.call_args.kwargs["overwrite"] is False


def test_secret_diagnostics_scrubbed():
    assert (
        scrub("Bearer private-value access_token=private-token")
        == "Bearer [REDACTED] access_token=[REDACTED]"
    )
    assert (
        digest(b"abc")
        == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    )


def test_state_commands_cannot_overlap(tmp_path):
    path = tmp_path / "state.json"
    lease = acquire_state_lock(path)
    try:
        with pytest.raises(ValueError, match="Another command"):
            acquire_state_lock(path)
    finally:
        lease.close()
    acquire_state_lock(path).close()


def test_snapshot_blob_tampering_rejected(settings, tmp_path, monkeypatch):
    import deployment.deploy as module

    monkeypatch.setattr(module, "ROOT", tmp_path)
    source = tmp_path / "snapshot" / "packages/module.py"
    source.parent.mkdir(parents=True)
    source.write_bytes(b"approved bytes")
    (tmp_path / "snapshot/snapshot_manifest.json").write_text(
        json.dumps({"files": {"packages/module.py": digest(b"approved bytes")}})
    )
    settings.update(source_mode="snapshot", source_snapshot_directory="snapshot")
    deployment = Deployment(settings, tmp_path / "state.json")
    assert deployment.blob("packages/module.py") == b"approved bytes"
    assert deployment.source_paths("packages/") == ["packages/module.py"]
    source.write_bytes(b"changed bytes")
    with pytest.raises(ValueError, match="changed after capture"):
        deployment.blob("packages/module.py")


def test_commit_inventory_omits_empty_pathspec(deployment, monkeypatch):
    import deployment.deploy as module

    command = Mock(return_value=b"a.py\nb.py\n")
    monkeypatch.setattr(module, "git", command)
    assert deployment.source_paths() == ["a.py", "b.py"]
    assert "" not in command.call_args.args


def test_extra_fixture_paths_cannot_escape(settings, tmp_path):
    settings["additional_files"] = [
        {"source": "projects/a.csv", "destination": "../outside.csv"}
    ]
    path = tmp_path / "settings.json"
    path.write_text(json.dumps(settings))
    with pytest.raises(ValueError):
        read_settings(path)


def test_acquired_data_is_separate_checksum_pinned_and_contained(tmp_path, monkeypatch):
    import deployment.deploy as module

    monkeypatch.setattr(module, "ROOT", tmp_path)
    path = tmp_path / ".databricks/advanced-data/sample.json"
    path.parent.mkdir(parents=True)
    path.write_bytes(b'{"genuine":true}\n')
    item = {
        "source": ".databricks/advanced-data/sample.json",
        "destination": "landing/sample.json",
        "sha256": digest(path.read_bytes()),
    }
    assert local_artifact(item) == path.read_bytes()
    path.write_bytes(b"changed")
    with pytest.raises(ValueError, match="changed after checksum"):
        local_artifact(item)
    item["source"] = "../outside.json"
    with pytest.raises(ValueError):
        local_artifact(item)
    item["source"] = "deployment/secret.json"
    with pytest.raises(ValueError, match="ignored data directory"):
        local_artifact(item)


def test_advanced_notebook_payload_and_python311_syntax():
    import ast

    source = (ROOT / "notebooks/demos/advanced_analytics_acceptance.py").read_text()
    assert source.count('"__DEPLOYMENT_JSON__"') == 1
    ast.parse(source, feature_version=(3, 11))


@pytest.mark.parametrize(
    "dirty,read_only,expected",
    [
        (True, False, "blocked_existing_changes_preserved"),
        (False, True, "inspection_only"),
        (False, False, "passed"),
    ],
)
def test_git_inspection_preserves_changes_and_strips_credentials(
    settings, monkeypatch, dirty, read_only, expected
):
    import subprocess

    calls = []

    def command(arguments, **_):
        action = tuple(arguments[3:])
        calls.append(action)
        responses = {
            ("status", "--porcelain"): " M notebooks/demos/framework_import_test.py"
            if dirty
            else "",
            ("branch", "--show-current"): "develop",
            ("rev-parse", "HEAD"): settings["approved_commit"],
            ("rev-parse", "origin/develop"): settings["approved_commit"],
            (
                "remote",
                "get-url",
                "origin",
            ): "https://synthetic-user:synthetic-password@github.com/Aditya-Gehlot/databricks-smart-city-lakehouse",
        }
        return SimpleNamespace(stdout=responses.get(action, "").encode())

    monkeypatch.setattr(subprocess, "run", command)
    utilities = Mock()
    spark = Mock()
    spark.range.return_value.count.return_value = 5
    spark.sql.return_value.first.return_value = ["synthetic-workspace-user"]
    exec(  # noqa: S102 -- Execute our generated notebook against mocked Spark and Git.
        git_notebook(settings, "# Databricks notebook source\n", read_only=read_only),
        {"dbutils": utilities, "spark": spark},
    )
    output = utilities.notebook.exit.call_args.args[0]
    result = json.loads(output)
    assert result["git"]["synchronization"] == expected
    assert result["git"]["expected_origin"] is True
    assert "synthetic-password" not in output
    assert (("fetch", "origin", "develop") in calls) == (expected == "passed")
