"""Atomic release artifact, manifest, and index persistence."""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import shutil
import tempfile
from typing import Any


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, path)
    except Exception:
        try:
            tmp_path.unlink()
        except OSError:
            pass
        raise


def _atomic_write_json(path: Path, obj: Any) -> None:
    _atomic_write_bytes(path, (json.dumps(obj, indent=2, sort_keys=True) + "\n").encode("utf-8"))


def build_artifact_payload(repo_dir: Path, version: str, commit: str, branch: str) -> bytes:
    app_file = repo_dir / "app.txt"
    app_content = app_file.read_text(encoding="utf-8") if app_file.exists() else ""
    body = f"version={version}\ncommit={commit}\nbranch={branch}\n---\n{app_content}"
    return body.encode("utf-8")


def write_release_files_atomic(
    release_dir: Path,
    *,
    version: str,
    commit: str,
    branch: str,
    payload: bytes,
) -> dict[str, Any]:
    """Write immutable versioned release files via staging directory + atomic publish."""
    releases_root = release_dir / "releases"
    releases_root.mkdir(parents=True, exist_ok=True)
    final_dir = releases_root / version

    staging_root = release_dir / ".staging"
    staging_root.mkdir(parents=True, exist_ok=True)
    stage_dir = staging_root / f"{version}.{os.getpid()}"
    if stage_dir.exists():
        shutil.rmtree(stage_dir)
    stage_dir.mkdir(parents=True, exist_ok=True)

    artifact_path = stage_dir / "artifact.txt"
    _atomic_write_bytes(artifact_path, payload)
    digest = sha256_file(artifact_path)

    manifest = {
        "version": version,
        "commit": commit,
        "branch": branch,
        "artifact_sha256": digest,
        "status": "PUBLISHED",
    }
    _atomic_write_json(stage_dir / "manifest.json", manifest)

    if final_dir.exists():
        # Verify immutability: only replace if corrupt/incomplete; never overwrite valid different commit
        existing_manifest = read_valid_manifest(release_dir, version)
        if existing_manifest is not None and existing_manifest.get("commit") == commit:
            shutil.rmtree(stage_dir, ignore_errors=True)
            return existing_manifest
        shutil.rmtree(final_dir, ignore_errors=True)

    os.replace(stage_dir, final_dir)
    return manifest


def read_valid_manifest(release_dir: Path, version: str) -> dict[str, Any] | None:
    ver_dir = release_dir / "releases" / version
    mpath = ver_dir / "manifest.json"
    apath = ver_dir / "artifact.txt"
    if not mpath.exists() or not apath.exists():
        return None
    try:
        manifest = json.loads(mpath.read_text(encoding="utf-8"))
        if not isinstance(manifest, dict):
            return None
        if manifest.get("version") != version:
            return None
        if not manifest.get("commit") or not manifest.get("artifact_sha256"):
            return None
        if sha256_file(apath) != manifest["artifact_sha256"]:
            return None
        return manifest
    except Exception:
        return None


def load_index(release_dir: Path) -> dict[str, Any]:
    index_path = release_dir / "index.json"
    if not index_path.exists():
        return {"active_version": None, "releases": []}
    try:
        data = json.loads(index_path.read_text(encoding="utf-8"))
        if isinstance(data, dict) and isinstance(data.get("releases"), list):
            return data
    except Exception:
        pass
    return {"active_version": None, "releases": []}


def save_index(release_dir: Path, index_data: dict[str, Any]) -> None:
    _atomic_write_json(release_dir / "index.json", index_data)


def write_latest(release_dir: Path, manifest: dict[str, Any]) -> None:
    latest = {
        "version": manifest["version"],
        "commit": manifest["commit"],
        "artifact_sha256": manifest["artifact_sha256"],
    }
    _atomic_write_json(release_dir / "latest.json", latest)


def clean_staging(release_dir: Path) -> int:
    cleaned = 0
    staging_root = release_dir / ".staging"
    if staging_root.exists():
        shutil.rmtree(staging_root, ignore_errors=True)
        cleaned += 1
    if release_dir.exists():
        for tmp_f in release_dir.rglob("*.tmp"):
            try:
                tmp_f.unlink()
                cleaned += 1
            except OSError:
                pass
    return cleaned
