"""Generate independent verification notebooks without modifying approved sources."""

import json


def notebook_result(name: str, fields: str = "") -> str:
    return (
        "\n# COMMAND ----------\nimport json\nimport platform\n"
        "dbutils.notebook.exit(json.dumps({"
        f'"status": "passed", "check": {name!r}, {fields}'
        '"python": platform.python_version()}))\n'
    )


def acceptance_notebook(settings: dict, artifacts: dict) -> str:
    files = {
        name: {"path": item["remote"], "sha256": item["sha256"]}
        for name, item in artifacts.items()
    }
    payload = json.dumps(
        {
            "files": files,
            "commit": settings["approved_commit"],
            "version": settings["package_version"],
        }
    )
    return """# Databricks notebook source
import hashlib
import importlib
import importlib.metadata
import json
import platform
import sys
import zipfile
from pathlib import Path

PAYLOAD = json.loads(PAYLOAD_LITERAL)
files = PAYLOAD["files"]
for item in files.values():
    assert hashlib.sha256(Path(item["path"]).read_bytes()).hexdigest() == item["sha256"]
manifest = json.loads(Path(files["artifact_manifest.json"]["path"]).read_text())
assert manifest["approved_commit"] == PAYLOAD["commit"]
assert manifest["package_version"] == PAYLOAD["version"]
distribution = importlib.metadata.distribution("lakehouse-framework")
assert distribution.version == PAYLOAD["version"]
assert not json.loads(distribution.read_text("direct_url.json") or "{}").get("dir_info", {}).get("editable")
installed = {str(f) for f in distribution.files if str(f).startswith("lakehouse_framework/") and str(f).endswith(".py")}
assert installed == set(manifest["expected_modules"])
assert len(installed) == manifest["expected_module_count"]
wheel = next(item["path"] for name, item in files.items() if name.endswith(".whl"))
with zipfile.ZipFile(wheel) as archive:
    assert {name for name in archive.namelist() if name.startswith("lakehouse_framework/") and name.endswith(".py")} == installed
    for name in sorted(installed):
        source = archive.read(name)
        assert hashlib.sha256(source).hexdigest() == manifest["source_sha256"][name]
        origin = Path(distribution.locate_file(name)).resolve()
        assert origin.read_bytes() == source
        module_name = name[:-3].replace("/", ".")
        if module_name.endswith(".__init__"):
            module_name = module_name[:-9]
        module = importlib.import_module(module_name)
        assert Path(module.__file__).resolve() == origin
import lakehouse_framework
import yaml
from lakehouse_framework.config import ConfigurationLoader, ConfigurationManager, merge_configurations
loader = ConfigurationLoader()
manager = ConfigurationManager()
base = loader.load(files["configs/base.json"]["path"])
environments = {env: files["configs/environments/" + env + ".json"]["path"] for env in ("dev", "test", "prod")}
results = {}
for name, fragment in (("nyc_311", "nyc_311.json"), ("nyc_taxi", "nyc_taxi.yaml")):
    layers = merge_configurations(base, loader.load(files["configs/datasets/" + fragment]["path"]))
    configurations = {env: manager.load(layers, environment=env, environment_overrides=environments) for env in environments}
    assert configurations["dev"].execution.parameters["batch_size"] == 100
    assert configurations["test"].execution.parameters["batch_size"] == 10
    assert configurations["prod"].execution.enabled is False
    runtime = manager.load(layers, environment="dev", environment_overrides=environments, runtime_overrides={"execution": {"parameters": {"batch_size": 7}}})
    assert runtime.execution.parameters["batch_size"] == 7
    assert runtime.name == name
    if name == "nyc_311":
        assert runtime.source.authentication.scope == "example_scope"
        assert runtime.to_diagnostics()["source"]["authentication"]["secret_ref"] == "[REDACTED]"
    results[name] = {"format": fragment.rsplit(".", 1)[-1], "dev_batch": 100, "test_batch": 10, "runtime_batch": 7, "prod_disabled": True}
# Production is a parsed template only: no source, secret, table or prod environment is accessed.
summary = {"status": "passed", "check": "acceptance", "approved_commit": PAYLOAD["commit"], "version": distribution.version, "python": platform.python_version(), "yaml_version": yaml.__version__, "module_count": len(installed), "module_origin": lakehouse_framework.__file__, "wheel_sha256": hashlib.sha256(Path(wheel).read_bytes()).hexdigest(), "verified_files": len(files), "datasets": results}
print(json.dumps(summary, indent=2))
dbutils.notebook.exit(json.dumps(summary))
""".replace("PAYLOAD_LITERAL", repr(payload))


def git_notebook(settings: dict, original: str, *, read_only=False) -> str:
    # Only the explicitly configured Git folder can be touched; no reset, clean,
    # checkout, force or permission operation exists in this workflow.
    payload = json.dumps(
        {
            "read_only": read_only,
            **{
                key: settings[key]
                for key in ("git_folder", "git_url", "git_branch", "approved_commit")
            },
        }
    )
    return (
        original
        + """
# COMMAND ----------
import json
import subprocess
import platform
from pathlib import Path
from urllib.parse import urlsplit
settings = json.loads(PAYLOAD_LITERAL)
settings["git_folder"] = settings["git_folder"].replace("{workspace_user}", spark.sql("SELECT current_user()").first()[0])
git_result = {"path": settings["git_folder"], "synchronization": "not_attempted"}
def git_command(*arguments):
    return subprocess.run(["git", "-C", settings["git_folder"], *arguments], capture_output=True, timeout=90, check=True).stdout.decode().strip()
try:
    dirty = git_command("status", "--porcelain")
    git_result["clean"] = not bool(dirty)
    git_result["branch"] = git_command("branch", "--show-current")
    git_result["head_before"] = git_command("rev-parse", "HEAD")
    origin = git_command("remote", "get-url", "origin")
    def safe_origin(value):
        parts = urlsplit(value)
        return {"host": parts.hostname, "path": parts.path.rstrip("/").removesuffix(".git")}
    git_result["origin"] = safe_origin(origin)
    git_result["expected_origin"] = safe_origin(origin) == safe_origin(settings["git_url"])
    git_result["changed_files"] = sorted(set(git_command("diff", "--name-only").splitlines() + git_command("diff", "--cached", "--name-only").splitlines() + git_command("ls-files", "--others", "--exclude-standard").splitlines()))[:50]
    if dirty:
        git_result["synchronization"] = "blocked_existing_changes_preserved"
    elif settings["read_only"]:
        git_result["synchronization"] = "inspection_only"
    elif not git_result["expected_origin"] or git_result["branch"] != settings["git_branch"]:
        git_result["synchronization"] = "blocked_unexpected_origin_or_branch"
    else:
        git_command("fetch", "origin", settings["git_branch"])
        remote = git_command("rev-parse", "origin/" + settings["git_branch"])
        git_result["remote_head"] = remote
        if remote != settings["approved_commit"]:
            git_result["synchronization"] = "blocked_remote_differs_from_approved_commit"
        else:
            git_command("merge", "--ff-only", "origin/" + settings["git_branch"])
            git_result["head_after"] = git_command("rev-parse", "HEAD")
            assert git_result["head_after"] == settings["approved_commit"]
            git_result["synchronization"] = "passed"
except (OSError, subprocess.SubprocessError) as error:
    git_result["synchronization"] = "unsupported_runtime_git_access"
    git_result["error_type"] = type(error).__name__
    git_result["returncode"] = getattr(error, "returncode", None)
    # Don't expose remote URL credentials or credential-helper output.
    git_result["manual_action"] = "Open this existing Git folder, inspect changes and pull develop after preserving them."
assert spark.range(1, 6).count() == 5
summary = {"status": "passed", "check": "git_connection", "spark_rows": 5, "python": platform.python_version(), "git": git_result}
print(json.dumps(summary, indent=2))
dbutils.notebook.exit(json.dumps(summary))
""".replace("PAYLOAD_LITERAL", repr(payload))
    )
