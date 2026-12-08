"""Capture an opt-in experiment's actual source and binary identity."""

import hashlib
import json
import platform
import subprocess
from pathlib import Path

from backend.app.services.v5_artifact_contract import file_sha256


SOURCE_ROOTS = {
    "backend/app": {".py"},
    "configs/plugins": {".json", ".yaml", ".yml"},
    "data/workloads/manifests": {".json"},
    "executor": {".go", ".mod", ".sum"},
}


def _git(root: Path, *args: str) -> str | None:
    try:
        result = subprocess.run(
            ["git", "-c", f"safe.directory={root.as_posix()}", *args],
            cwd=root, capture_output=True, check=True, timeout=8, encoding="utf-8",
        )
        return result.stdout.strip()
    except (OSError, subprocess.SubprocessError, UnicodeError):
        return None


def runtime_source_identity(root: Path) -> dict:
    sources = {}
    for name, suffixes in SOURCE_ROOTS.items():
        for path in sorted((root / name).rglob("*")):
            if path.suffix in suffixes and path.is_file() and not path.is_symlink():
                sources[path.relative_to(root).as_posix()] = file_sha256(path)
    canonical = json.dumps(sources, sort_keys=True, separators=(",", ":")).encode()
    dirty = _git(root, "status", "--porcelain", "--untracked-files=normal")
    revision = _git(root, "rev-parse", "HEAD")
    return {
        "git_head": revision,
        "working_tree_frozen": bool(revision and dirty == ""),
        "runtime_source_sha256": hashlib.sha256(canonical).hexdigest(),
        "runtime_files": sources,
    }


def write_run_identity(run_dir: Path, before: dict, after: dict, effective_plan_digest: str) -> None:
    binaries = {
        path.name: file_sha256(path)
        for path in sorted((run_dir / "bin").glob("mbe-*.exe"))
    }
    identity = {
        "schema_version": "mbe_v6_run_identity_v1",
        "effective_plan_digest": effective_plan_digest,
        "source": before,
        "source_unchanged_during_run": before["runtime_source_sha256"] == after["runtime_source_sha256"],
        "runtime_binary_sha256": binaries,
        "os": platform.system(),
        "os_release": platform.release(),
        "machine": platform.machine(),
        "python": platform.python_version(),
    }
    (run_dir / "v6_run_identity.json").write_text(json.dumps(identity, sort_keys=True, indent=2) + "\n", encoding="utf-8")
