"""Non-destructive, commit-pinned Databricks development verification.

Run with: python -m deployment.deploy --help
Credentials are delegated to SDK unified authentication and the CLI OAuth profile.
State contains only artifact checksums, object IDs and verification evidence.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import io
import json
import re
import subprocess
import sys
import time
import uuid
import venv
import zipfile
from datetime import UTC, datetime
from pathlib import Path, PurePosixPath

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = "packages/lakehouse_framework"
CONFIG_ROOT = "projects/smart_city/configs"


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def git(*args: str) -> bytes:
    return subprocess.run(
        ["git", *args], cwd=ROOT, check=True, capture_output=True
    ).stdout


def safe_relative(value: str) -> str:
    path = PurePosixPath(value)
    if (
        not value
        or path.is_absolute()
        or ".." in path.parts
        or "\\" in value
        or ":" in value
    ):
        raise ValueError("Expected a safe repository-relative path")
    return value


def read_settings(path: Path) -> dict:
    settings = json.loads(path.read_text(encoding="utf-8"))
    # This workflow is deliberately restricted to the development environment.
    expected = {
        "profile": "smartcity-dev",
        "host": "https://dbc-55a80da0-202b.cloud.databricks.com",
        "catalog": "smartcity_dev",
        "schema": "config",
        "volume": "framework_artifacts",
    }
    if any(settings.get(key) != value for key, value in expected.items()):
        raise ValueError(
            "Deployment target is outside the authorized smartcity_dev environment"
        )
    if not re.fullmatch(r"[0-9a-f]{40}", settings["approved_commit"]):
        raise ValueError("A full approved Git commit is required")
    for key in ("artifact_directory", "volume_subdirectory"):
        safe_relative(settings[key])
    for name in settings["configuration_files"]:
        safe_relative(name)
    mode = settings.get("source_mode", "commit")
    if mode not in {"commit", "snapshot"}:
        raise ValueError("Unsupported source mode")
    if mode == "snapshot":
        safe_relative(settings["source_snapshot_directory"])
    for item in settings.get("additional_files", []):
        safe_relative(item["source"])
        safe_relative(item["destination"])
    for item in settings.get("local_artifacts", []):
        local_artifact(item)
    if settings["workspace_root"] != "/Shared/smartcity_dev_verification":
        raise ValueError(
            "Workspace root must be the isolated development verification folder"
        )
    return settings


def local_artifact(item):
    """Checksum-pinned acquisition data is separate from committed code provenance."""
    source = safe_relative(item["source"])
    safe_relative(item["destination"])
    allowed = (ROOT / ".databricks/advanced-data").resolve()
    path = (ROOT / source).resolve()
    if not path.is_relative_to(allowed) or not path.is_file():
        raise ValueError(
            "Local acquisition artifacts must reside in the ignored data directory"
        )
    if not re.fullmatch(r"[0-9a-f]{64}", item["sha256"]):
        raise ValueError("Acquisition artifacts require a full pinned SHA-256")
    if path.stat().st_size > 64 * 1024 * 1024:
        raise ValueError("Acquisition artifact exceeds the bounded deployment size")
    data = path.read_bytes()
    if digest(data) != item["sha256"]:
        raise ValueError("Acquisition artifact changed after checksum pinning")
    return data


class Deployment:
    def __init__(self, settings: dict, state_path: Path, client=None):
        self.cfg = settings
        self.state_path = state_path
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        self.state = json.loads(state_path.read_text()) if state_path.exists() else {}
        self.fingerprint = digest(json.dumps(settings, sort_keys=True).encode())
        if self.state and self.state.get("settings_sha256") != self.fingerprint:
            raise ValueError(
                "Use a fresh state file after changing deployment settings"
            )
        self.state.setdefault("settings_sha256", self.fingerprint)
        self.state.setdefault(
            "deployment_id",
            datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ-") + uuid.uuid4().hex[:8],
        )
        self._client = client

    @property
    def client(self):
        if self._client is None:
            from databricks.sdk import WorkspaceClient

            self._client = WorkspaceClient(profile=self.cfg["profile"])
        if self._client.config.host.rstrip("/") != self.cfg["host"]:
            raise ValueError(
                "Authenticated workspace does not match deployment configuration"
            )
        return self._client

    @property
    def volume_root(self) -> str:
        c = self.cfg
        return f"/Volumes/{c['catalog']}/{c['schema']}/{c['volume']}"

    @property
    def remote_root(self) -> str:
        return f"{self.volume_root}/{self.cfg['volume_subdirectory']}"

    @property
    def workspace_root(self) -> str:
        return self.cfg["workspace_root"] + "/" + self.state["deployment_id"]

    @property
    def staging(self) -> Path:
        return self.state_path.parent / self.state["deployment_id"]

    def save(self):
        self.state_path.write_text(
            json.dumps(self.state, indent=2) + "\n", encoding="utf-8"
        )

    def blob(self, name: str) -> bytes:
        if self.cfg.get("source_mode") == "snapshot":
            root = ROOT / self.cfg["source_snapshot_directory"]
            index = json.loads((root / "snapshot_manifest.json").read_text())
            content = (root / safe_relative(name)).read_bytes()
            if digest(content) != index["files"].get(name):
                raise ValueError("Snapshot file changed after capture: " + name)
            return content
        return git("show", self.cfg["approved_commit"] + ":" + safe_relative(name))

    def source_paths(self, prefix=""):
        if self.cfg.get("source_mode") == "snapshot":
            root = ROOT / self.cfg["source_snapshot_directory"]
            index = json.loads((root / "snapshot_manifest.json").read_text())
            return sorted(name for name in index["files"] if name.startswith(prefix))
        return (
            git(
                "ls-tree",
                "-r",
                "--name-only",
                self.cfg["approved_commit"],
                *([prefix] if prefix else []),
            )
            .decode()
            .splitlines()
        )

    def snapshot(self):
        """Capture authorized, uncommitted milestone source without staging or committing."""
        if self.cfg.get("source_mode") != "snapshot":
            raise ValueError("snapshot requires source_mode=snapshot")
        target = ROOT / self.cfg["source_snapshot_directory"]
        target.mkdir(parents=True, exist_ok=False)
        files = {}
        names = (
            git("ls-files", "--cached", "--others", "--exclude-standard", "-z")
            .decode()
            .split("\0")
        )
        for name in sorted(set(names)):
            if not name or not name.startswith(
                (
                    PACKAGE + "/",
                    "projects/",
                    "notebooks/",
                    "tests/",
                    "deployment/",
                    "docs/",
                    "README.md",
                )
            ):
                continue
            path = ROOT / safe_relative(name)
            if not path.is_file():
                continue
            if path.is_symlink():
                raise ValueError("Snapshot inputs cannot be symbolic links")
            data = path.read_bytes()
            destination = target / name
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(data)
            files[name] = digest(data)
        index = {
            "source_mode": "uncommitted_worktree_snapshot",
            "base_commit": git("rev-parse", "HEAD").decode().strip(),
            "files": files,
        }
        if index["base_commit"] != self.cfg["approved_commit"]:
            raise ValueError("Snapshot baseline commit differs from settings")
        if any(
            digest((ROOT / name).read_bytes()) != checksum
            for name, checksum in files.items()
        ):
            raise ValueError(
                "Working files changed during source capture; use a fresh snapshot"
            )
        (target / "snapshot_manifest.json").write_text(
            json.dumps(index, indent=2) + "\n"
        )
        print("Immutable source snapshot:", target, "files:", len(files))

    def extract_package(self) -> Path:
        target = self.staging / "committed-repository"
        names = self.source_paths()
        for name in names:
            local = target / safe_relative(name)
            local.parent.mkdir(parents=True, exist_ok=True)
            local.write_bytes(self.blob(name))
        return target / PACKAGE

    def probe(self):
        w = self.client
        user = w.current_user.me()
        results = {"host": w.config.host, "authenticated": bool(user.active)}
        results["catalogs"] = sorted(x.name for x in w.catalogs.list())
        results["schemas"] = sorted(
            x.name for x in w.schemas.list(catalog_name=self.cfg["catalog"])
        )
        results["volumes"] = sorted(
            x.full_name
            for x in w.volumes.list(
                catalog_name=self.cfg["catalog"], schema_name=self.cfg["schema"]
            )
        )
        results["volume_read"] = True
        results["volume_entries"] = [
            x.path for x in w.files.list_directory_contents(self.volume_root)
        ]
        results["jobs_list"] = True
        results["existing_job_count"] = sum(1 for _ in w.jobs.list())
        results["repos_api"] = [
            {
                "id": x.id,
                "path": x.path,
                "branch": x.branch,
                "head_commit_id": x.head_commit_id,
            }
            for x in w.repos.list()
        ]
        # Modern Git-CLI folders are intentionally omitted by the Repos API.
        folders = []
        for parent in ("/Repos", "/Users/" + user.user_name, "/Shared"):
            for item in w.workspace.list(parent):
                if item.directory_info and item.directory_info.is_git_folder:
                    folders.append(item.path)
        results["git_cli_folders"] = folders
        results["workspace_list"] = True
        self.state["connection"] = results
        self.save()
        print(json.dumps(results, indent=2))

    def build(self):
        """Build only a clean extracted commit into a new directory; never reuse dist."""
        if (ROOT / self.cfg["artifact_directory"]).exists():
            raise ValueError(
                "Configured artifact directory exists; preserve it and use a fresh release"
            )
        source = self.extract_package()
        output = self.staging / ("fresh-build-" + uuid.uuid4().hex[:8])
        if self.cfg.get("source_mode") == "snapshot":
            output = ROOT / self.cfg["artifact_directory"]
            if output.exists():
                raise ValueError(
                    "Build output already exists; choose a fresh artifact directory"
                )
        output.mkdir(parents=True)
        environment = ROOT / ".databricks" / "tmp" / ("build-" + uuid.uuid4().hex[:8])
        venv.EnvBuilder(with_pip=True).create(environment)
        python = environment / (
            "Scripts/python.exe" if sys.platform == "win32" else "bin/python"
        )
        # Isolate release metadata as well as imports from newer local development installs.
        subprocess.run(
            [str(python), "-m", "pip", "install", "--editable", str(source) + "[dev]"],
            check=True,
            env=self.build_env(source),
        )
        # Run the committed unit suite before building. No current worktree code is imported.
        subprocess.run(
            [str(python), "-m", "pytest", str(source / "tests"), "-q", "--no-cov"],
            cwd=source,
            check=True,
            env=self.build_env(source),
        )
        subprocess.run(
            [
                str(python),
                "-m",
                "build",
                "--wheel",
                "--outdir",
                str(output),
                str(source),
            ],
            check=True,
            env=self.build_env(source),
        )
        wheels = list(output.glob("*.whl"))
        if len(wheels) != 1:
            raise ValueError("Fresh build must contain exactly one wheel")
        wheel = wheels[0]
        subprocess.run(
            [
                str(python),
                "-I",
                str(source / "scripts/verify_wheel.py"),
                str(wheel),
                "--expected-version",
                self.cfg["package_version"],
                "--expected-source",
                str(source),
            ],
            check=True,
            env=self.build_env(source),
        )
        with zipfile.ZipFile(wheel) as archive:
            modules = {
                n: digest(archive.read(n))
                for n in archive.namelist()
                if n.startswith("lakehouse_framework/") and n.endswith(".py")
            }
        manifest = {
            "approved_commit": self.cfg["approved_commit"],
            "package_version": self.cfg["package_version"],
            "wheel": {
                "filename": wheel.name,
                "sha256": digest(wheel.read_bytes()),
                "size_bytes": wheel.stat().st_size,
            },
            "source_sha256": modules,
            "expected_modules": sorted(modules),
            "expected_module_count": len(modules),
        }
        if self.cfg.get("source_mode") == "snapshot":
            manifest["approved_commit"] = None
            manifest["base_commit"] = self.cfg["approved_commit"]
            manifest["source_mode"] = "uncommitted_worktree_snapshot"
            manifest["snapshot_sha256"] = digest(
                (
                    ROOT
                    / self.cfg["source_snapshot_directory"]
                    / "snapshot_manifest.json"
                ).read_bytes()
            )
        (output / "artifact_manifest.json").write_text(
            json.dumps(manifest, indent=2) + "\n"
        )
        self.state["fresh_build"] = str(output)
        self.state["fresh_build_verification"] = {
            "status": "passed",
            "approved_commit": self.cfg["approved_commit"]
            if self.cfg.get("source_mode", "commit") == "commit"
            else None,
            "base_commit": self.cfg["approved_commit"],
            "source_mode": self.cfg.get("source_mode", "commit"),
            "unit_tests": "selected source suite passed in isolated development environment",
            "installed_wheel_verifier": "passed in fresh base-only environment",
            "module_count": len(modules),
            "wheel_sha256": manifest["wheel"]["sha256"],
        }
        self.save()
        if self.cfg.get("source_mode", "commit") == "commit":
            self.publish_build()
        print("Fresh verified build:", output)
        print("Verified artifact directory:", ROOT / self.cfg["artifact_directory"])

    def publish_build(self):
        """Publish verified bytes to a new configured path without rebuilding/replacing."""
        output = Path(self.state["fresh_build"])
        manifest = json.loads((output / "artifact_manifest.json").read_text())
        receipt = self.state["fresh_build_verification"]
        wheel_name = safe_relative(manifest["wheel"]["filename"])
        if (
            Path(wheel_name).name != wheel_name
            or receipt["status"] != "passed"
            or receipt["wheel_sha256"] != manifest["wheel"]["sha256"]
            or manifest["approved_commit"] != self.cfg["approved_commit"]
            or manifest["package_version"] != self.cfg["package_version"]
            or digest((output / wheel_name).read_bytes()) != receipt["wheel_sha256"]
        ):
            raise ValueError("Fresh build provenance differs from deployment settings")
        destination = ROOT / safe_relative(self.cfg["artifact_directory"])
        destination.mkdir(parents=True, exist_ok=False)
        for name in (wheel_name, "artifact_manifest.json"):
            with (destination / name).open("xb") as stream:
                stream.write((output / name).read_bytes())
        self.state["published_build"] = str(destination)
        self.save()

    @staticmethod
    def build_env(source):
        import os

        env = dict(os.environ)
        env["PYTHONPATH"] = str(source / "src")
        temporary = ROOT / ".databricks" / "tmp"
        temporary.mkdir(parents=True, exist_ok=True)
        env["TEMP"] = str(temporary)
        env["TMP"] = str(temporary)
        return env

    def prepare(self):
        local = ROOT / self.cfg["artifact_directory"]
        manifest = json.loads((local / "artifact_manifest.json").read_text())
        provenance_matches = (
            manifest.get("approved_commit") == self.cfg["approved_commit"]
        )
        if self.cfg.get("source_mode") == "snapshot":
            provenance_matches = manifest.get("base_commit") == self.cfg[
                "approved_commit"
            ] and manifest.get("snapshot_sha256") == digest(
                (
                    ROOT
                    / self.cfg["source_snapshot_directory"]
                    / "snapshot_manifest.json"
                ).read_bytes()
            )
        if (
            not provenance_matches
            or manifest["package_version"] != self.cfg["package_version"]
        ):
            raise ValueError("Manifest does not identify the approved release")
        wheel = local / safe_relative(manifest["wheel"]["filename"])
        data = wheel.read_bytes()
        if (
            digest(data) != manifest["wheel"]["sha256"]
            or len(data) != manifest["wheel"]["size_bytes"]
        ):
            raise ValueError("Wheel checksum or length differs from approved manifest")
        names = self.source_paths(PACKAGE + "/src/lakehouse_framework/")
        sources = {
            n.removeprefix(PACKAGE + "/src/"): self.blob(n)
            for n in names
            if n.endswith(".py")
        }
        with zipfile.ZipFile(wheel) as archive:
            packaged = {
                n
                for n in archive.namelist()
                if n.startswith("lakehouse_framework/") and n.endswith(".py")
            }
            if (
                packaged != set(sources)
                or packaged != set(manifest["expected_modules"])
                or len(packaged) != manifest["expected_module_count"]
            ):
                raise ValueError("Approved module inventories differ")
            for name, content in sources.items():
                if (
                    archive.read(name) != content
                    or digest(content) != manifest["source_sha256"][name]
                ):
                    raise ValueError(
                        "Wheel module differs from approved Git source: " + name
                    )
        staged = self.staging / "configs"
        files = {
            wheel.name: str(wheel),
            "artifact_manifest.json": str(local / "artifact_manifest.json"),
        }
        for relative in self.cfg["configuration_files"]:
            path = staged / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(self.blob(CONFIG_ROOT + "/" + relative))
            files["configs/" + relative] = str(path)
        for item in self.cfg.get("additional_files", []):
            name = item["destination"]
            if name in files:
                raise ValueError("Duplicate artifact destination")
            path = self.staging / "uploads" / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(self.blob(item["source"]))
            files[name] = str(path)
        for item in self.cfg.get("local_artifacts", []):
            name = item["destination"]
            if name in files:
                raise ValueError("Duplicate acquisition artifact destination")
            content = local_artifact(item)
            path = self.staging / "uploads" / safe_relative(name)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(content)
            files[name] = str(path)
        self.state["artifacts"] = {
            name: {
                "local": path,
                "sha256": digest(Path(path).read_bytes()),
                "remote": self.remote_root + "/" + name,
            }
            for name, path in files.items()
        }
        self.state["source_verification"] = {
            "source_mode": self.cfg.get("source_mode", "commit"),
            "snapshot_sha256": manifest.get("snapshot_sha256"),
            "commit": self.cfg["approved_commit"],
            "version": self.cfg["package_version"],
            "modules": len(sources),
            "wheel_sha256": digest(data),
            "status": "passed",
        }
        self.save()
        print(json.dumps(self.state["source_verification"]))

    def put(self, path: str, content: bytes):
        from databricks.sdk.errors import NotFound

        if not path.startswith(self.remote_root + "/"):
            raise ValueError("Upload path outside this development artifact directory")
        try:
            existing = self.client.files.download(path)
        except NotFound:
            self.client.files.create_directory(str(PurePosixPath(path).parent))
            self.client.files.upload(path, io.BytesIO(content), overwrite=False)
        else:
            with existing.contents as stream:
                if digest(stream.read()) != digest(content):
                    raise ValueError(
                        "Historical artifact collision; choose a new directory: " + path
                    )
        with self.client.files.download(path).contents as stream:
            if digest(stream.read()) != digest(content):
                raise ValueError("Remote checksum verification failed: " + path)

    def upload(self):
        self.prepare()
        for item in self.state["artifacts"].values():
            content = Path(item["local"]).read_bytes()
            if digest(content) != item["sha256"]:
                raise ValueError("Local artifact changed after preparation")
            self.put(item["remote"], content)
            item["remote_verified"] = True
            self.save()
        print("Remote SHA-256 verified for", len(self.state["artifacts"]), "files")

    def notebooks(self):
        from databricks.sdk.service.workspace import (
            ExportFormat,
            ImportFormat,
            Language,
        )

        from deployment.notebooks import (
            acceptance_notebook,
            git_notebook,
            notebook_result,
        )

        if not all(x.get("remote_verified") for x in self.state["artifacts"].values()):
            raise ValueError("Upload and verify artifacts before notebook deployment")
        foundation = self.blob("notebooks/demos/framework_import_test.py").decode()
        if foundation.count('IMPORT_MODE = "development"') != 1:
            raise ValueError("Expected one explicit development-mode assignment")
        foundation = foundation.replace(
            'IMPORT_MODE = "development"', 'IMPORT_MODE = "wheel"'
        )
        foundation += '\nassert run_id != batch_id\nassert columns == ["record_id", "display_name"]\nassert context.to_dict()["metadata"]["connection"]["api_token"] == "[REDACTED]"\nassert sample_df.count() == 2\n'
        contents = {
            "configuration": self.blob(
                "notebooks/demos/configuration_framework_test.py"
            ).decode()
            + notebook_result("configuration"),
            "foundation": foundation
            + notebook_result("foundation", '"spark_rows": sample_df.count(),'),
            "acceptance": acceptance_notebook(self.cfg, self.state["artifacts"]),
            "git_connection": git_notebook(
                self.cfg, self.blob("notebooks/demos/git_connection_test.py").decode()
            ),
        }
        if self.cfg.get("verification_kind") in {
            "bronze",
            "incremental",
            "quality_silver",
            "advanced_analytics",
        }:
            payload = {
                "settings": self.cfg,
                "artifacts": self.state["artifacts"],
                "deployment_id": self.state["deployment_id"],
            }
            kind = self.cfg["verification_kind"]
            content = self.blob(f"notebooks/demos/{kind}_acceptance.py").decode()
            marker = '"__DEPLOYMENT_JSON__"'
            if content.count(marker) != 1:
                raise ValueError("Expected one deployment payload marker")
            contents = {
                kind + "_integration": content.replace(
                    marker, repr(json.dumps(payload))
                )
            }
            if kind == "quality_silver" and self.cfg.get("run_incremental_regression"):
                regression = self.blob(
                    "notebooks/demos/incremental_acceptance.py"
                ).decode()
                regression = regression.replace(
                    '"0.2.0.dev4"', repr(self.cfg["package_version"])
                )
                if regression.count(marker) != 1:
                    raise ValueError("Expected one regression deployment marker")
                contents["incremental_regression"] = regression.replace(
                    marker, repr(json.dumps(payload))
                )
            if kind == "advanced_analytics" and self.cfg.get("run_quality_regression"):
                regression = self.blob(
                    "notebooks/demos/quality_silver_acceptance.py"
                ).decode()
                if regression.count(marker) != 1:
                    raise ValueError(
                        "Expected one quality regression deployment marker"
                    )
                contents["quality_silver_regression"] = regression.replace(
                    marker, repr(json.dumps(payload))
                )
        self.client.workspace.mkdirs(self.workspace_root)
        result = {}
        for name, content in contents.items():
            path = self.workspace_root + "/" + name
            try:
                self.client.workspace.import_(
                    path,
                    content=base64.b64encode(content.encode()).decode(),
                    format=ImportFormat.SOURCE,
                    language=Language.PYTHON,
                    overwrite=False,
                )
            except Exception as error:
                from databricks.sdk.errors import ResourceAlreadyExists

                if not isinstance(error, ResourceAlreadyExists):
                    raise
                # Importing SOURCE strips the notebook header on some API versions.
                exported = self.client.workspace.export(
                    path, format=ExportFormat.SOURCE
                )
                actual = (
                    base64.b64decode(exported.content)
                    .decode()
                    .replace("\r\n", "\n")
                    .strip()
                )
                if actual != content.replace("\r\n", "\n").strip():
                    raise ValueError(
                        "Existing notebook differs; use a fresh state"
                    ) from None
            result[name] = {"path": path, "sha256": digest(content.encode())}
            local = self.staging / "notebooks" / (name + ".py")
            local.parent.mkdir(parents=True, exist_ok=True)
            local.write_text(content, encoding="utf-8")
        self.state["notebooks"] = result
        self.save()
        print("Deployed independent notebooks:", self.workspace_root)

    def job_payload(self):
        tasks = []
        previous = None
        for name, item in self.state["notebooks"].items():
            task = {
                "task_key": name,
                "notebook_task": {"notebook_path": item["path"], "source": "WORKSPACE"},
                "environment_key": "verification",
                "timeout_seconds": self.cfg["task_timeout_seconds"],
                "max_retries": 0,
                "disable_auto_optimization": True,
            }
            if previous:
                task["depends_on"] = [{"task_key": previous}]
            tasks.append(task)
            previous = name
        wheel = next(
            x["remote"]
            for key, x in self.state["artifacts"].items()
            if key.endswith(".whl")
        )
        return {
            "name": "smartcity_dev-verification-" + self.state["deployment_id"],
            "max_concurrent_runs": 1,
            "timeout_seconds": 3600,
            "tasks": tasks,
            "environments": [
                {
                    "environment_key": "verification",
                    "spec": {
                        "environment_version": self.cfg["environment_version"],
                        "dependencies": [wheel, self.cfg["yaml_dependency"]]
                        + (
                            [self.cfg["coverage_dependency"]]
                            if self.cfg.get("coverage_dependency")
                            else []
                        ),
                    },
                }
            ],
            "tags": {
                "environment": "smartcity_dev",
                (
                    "base_commit"
                    if self.cfg.get("source_mode") == "snapshot"
                    else "approved_commit"
                ): self.cfg["approved_commit"],
                "framework_version": self.cfg["package_version"],
            },
        }

    def create_job(self):
        from databricks.sdk.service.jobs import JobEnvironment, Task

        if "job_id" in self.state:
            print("Reusing this deployment's job:", self.state["job_id"])
            return
        payload = self.job_payload()
        self.state["job_definition"] = payload
        self.save()
        response = self.client.jobs.create(
            **{
                **payload,
                "tasks": [Task.from_dict(x) for x in payload["tasks"]],
                "environments": [
                    JobEnvironment.from_dict(x) for x in payload["environments"]
                ],
            }
        )
        self.state["job_id"] = response.job_id
        self.save()
        print("Created unscheduled Serverless job:", response.job_id)

    def run(self):
        if "run_id" in self.state:
            print("Existing run retained; collect its result:", self.state["run_id"])
            return
        response = self.client.jobs.run_now(
            self.state["job_id"], idempotency_token=self.state["deployment_id"]
        )
        self.state["run_id"] = response.run_id
        self.save()
        print("Started run:", response.run_id)

    def git_status(self):
        """Read-only Git diagnostics in Serverless; repeat to collect the same run."""
        from databricks.sdk.service.jobs import JobEnvironment, Task
        from databricks.sdk.service.workspace import ImportFormat, Language

        from deployment.notebooks import git_notebook

        if "git_status_run_id" not in self.state:
            path = self.workspace_root + "/git_status_" + uuid.uuid4().hex[:8]
            content = git_notebook(
                self.cfg, "# Databricks notebook source\n", read_only=True
            )
            self.client.workspace.mkdirs(self.workspace_root)
            self.client.workspace.import_(
                path,
                content=base64.b64encode(content.encode()).decode(),
                format=ImportFormat.SOURCE,
                language=Language.PYTHON,
                overwrite=False,
            )
            run = self.client.jobs.submit(
                run_name="smartcity_dev-read-only-git-status",
                tasks=[
                    Task.from_dict(
                        {
                            "task_key": "git_status",
                            "notebook_task": {
                                "notebook_path": path,
                                "source": "WORKSPACE",
                            },
                            "environment_key": "git_status",
                            "timeout_seconds": 600,
                            "max_retries": 0,
                            "disable_auto_optimization": True,
                        }
                    )
                ],
                environments=[
                    JobEnvironment.from_dict(
                        {
                            "environment_key": "git_status",
                            "spec": {
                                "environment_version": self.cfg["environment_version"]
                            },
                        }
                    )
                ],
                timeout_seconds=600,
                idempotency_token=self.state["deployment_id"] + "-git-status",
            )
            self.state["git_status_run_id"] = run.run_id
            self.state["git_status_notebook"] = path
            self.save()
        run = self.client.jobs.get_run(self.state["git_status_run_id"])
        result = {
            "run_id": run.run_id,
            "state": run.state.as_dict() if run.state else {},
            "url": run.run_page_url,
        }
        if result["state"].get("life_cycle_state") == "TERMINATED":
            output = self.client.jobs.get_run_output(run.tasks[0].run_id)
            if output.notebook_output and output.notebook_output.result:
                result["result"] = json.loads(output.notebook_output.result)
            if output.error:
                result["error"] = scrub(output.error)
        self.state["git_status"] = result
        self.save()
        print(json.dumps(result, indent=2))

    def collect(self, *, verbose=True):
        run = self.client.jobs.get_run(self.state["run_id"])
        result = {
            "run_id": run.run_id,
            "url": run.run_page_url,
            "state": run.state.as_dict() if run.state else {},
            "tasks": [],
        }
        for task in run.tasks or []:
            item = {
                "task": task.task_key,
                "run_id": task.run_id,
                "state": task.state.as_dict() if task.state else {},
            }
            if item["state"].get("life_cycle_state") in {
                "TERMINATED",
                "SKIPPED",
                "INTERNAL_ERROR",
            }:
                output = self.client.jobs.get_run_output(task.run_id)
                if output.notebook_output and output.notebook_output.result:
                    item["result"] = json.loads(output.notebook_output.result)
                    item["truncated"] = output.notebook_output.truncated
                if output.error:
                    # SDK auth headers are never logged. Error text is sanitized defensively.
                    item["error"] = scrub(output.error)
            result["tasks"].append(item)
        self.state["runtime"] = result
        self.save()
        if verbose:
            print(json.dumps(result, indent=2))

    def wait(self):
        """Poll an existing run, collect actual task outputs and verify completion."""
        deadline = time.monotonic() + 3700
        previous = None
        while time.monotonic() < deadline:
            self.collect(verbose=False)
            state = self.state["runtime"]["state"]
            if state != previous:
                print(json.dumps(state), flush=True)
                previous = state
            if state.get("life_cycle_state") in {
                "TERMINATED",
                "SKIPPED",
                "INTERNAL_ERROR",
            }:
                self.verify()
                return
            time.sleep(10)
        raise TimeoutError(
            "Run is still active; use collect or wait again. It was not cancelled."
        )

    def verify(self):
        # Re-read every remote artifact after execution, not just its upload response.
        for item in self.state["artifacts"].values():
            with self.client.files.download(item["remote"]).contents as stream:
                if digest(stream.read()) != item["sha256"]:
                    raise ValueError("Post-run remote artifact checksum mismatch")
        self.collect()
        runtime = self.state["runtime"]
        if runtime["state"].get("result_state") != "SUCCESS":
            raise ValueError(
                "Databricks run is not successful; inspect the saved runtime evidence"
            )
        expected = set(self.state["notebooks"])
        completed = {
            x["task"]
            for x in runtime["tasks"]
            if x["state"].get("result_state") == "SUCCESS"
            and x.get("result", {}).get("status") == "passed"
            and not x.get("truncated")
        }
        if expected != completed:
            raise ValueError("Missing successful, structured notebook evidence")
        git_check = next(
            (
                x["result"].get("git", {})
                for x in runtime["tasks"]
                if x["task"] == "git_connection"
            ),
            {},
        )
        diagnostic = self.state.get("git_status", {}).get("result", {}).get("git", {})
        if diagnostic.get("head_before") == self.cfg["approved_commit"]:
            git_check = diagnostic
        git_status = git_check.get("synchronization", "not_verified")
        if self.cfg.get("verification_kind") in {
            "bronze",
            "incremental",
            "quality_silver",
            "advanced_analytics",
        }:
            git_status = "not_requested_independent_deployment"
        self.state["deployment_verification"] = {
            "status": "passed"
            if git_status in {"passed", "not_requested_independent_deployment"}
            else "passed_with_pending_git_synchronization",
            "framework_runtime_status": "passed",
            "git_synchronization": git_status,
            "git_inspection": git_check,
            "verified_utc": datetime.now(UTC).isoformat(),
            "remote_files": len(self.state["artifacts"]),
            "tasks": sorted(completed),
        }
        self.save()
        print(json.dumps(self.state["deployment_verification"]))


def scrub(value: str) -> str:
    value = re.sub(r"(?i)(bearer\s+)[^\s\"']+", r"\1[REDACTED]", value)
    return re.sub(
        r"(?i)((?:access_token|refresh_token|client_secret|authorization)\s*[=:]\s*)[^\s,;]+",
        r"\1[REDACTED]",
        value,
    )


def acquire_state_lock(state_path: Path):
    """Hold an OS lock for a command's lifetime; prevent concurrent state loss."""
    state_path.parent.mkdir(parents=True, exist_ok=True)
    handle = state_path.with_suffix(".lock").open("a+b")
    try:
        if sys.platform == "win32":
            import msvcrt

            if handle.tell() == 0:
                handle.write(b"0")
                handle.flush()
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.close()
        raise ValueError(
            "Another command is using this state file; retry after it finishes"
        ) from None
    return handle


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command",
        choices=[
            "probe",
            "snapshot",
            "build",
            "prepare",
            "upload",
            "notebooks",
            "create-job",
            "run",
            "git-status",
            "collect",
            "wait",
            "verify",
            "deploy",
        ],
    )
    parser.add_argument(
        "--settings", type=Path, default=ROOT / "deployment/smartcity-dev.json"
    )
    parser.add_argument(
        "--state", type=Path, default=ROOT / ".databricks/deployments/step15.json"
    )
    args = parser.parse_args()
    state_lock = acquire_state_lock(args.state.resolve())
    deployment = Deployment(read_settings(args.settings), args.state.resolve())
    try:
        if args.command == "deploy":
            for name in (
                "probe",
                "prepare",
                "upload",
                "notebooks",
                "create_job",
                "run",
            ):
                getattr(deployment, name)()
        else:
            getattr(deployment, args.command.replace("-", "_"))()
        if deployment.state.get("last_error", {}).get("operation") == args.command:
            deployment.state.pop("last_error")
            deployment.save()
    except Exception as error:  # noqa: BLE001 -- CLI boundary saves sanitized diagnostics.
        # Avoid dumping SDK configuration or credential-bearing subprocess output.
        code = getattr(error, "error_code", None)
        deployment.state["last_error"] = {
            "operation": args.command,
            "type": type(error).__name__,
            "code": code,
            "message": scrub(str(error))
            if not isinstance(error, subprocess.CalledProcessError)
            else "Subprocess failed; inspect its non-authentication operation locally.",
        }
        deployment.save()
        print(json.dumps(deployment.state["last_error"]), file=sys.stderr)
        raise SystemExit(1) from None
    finally:
        state_lock.close()


if __name__ == "__main__":
    main()
