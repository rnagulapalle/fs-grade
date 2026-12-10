"""Release artifact, manifest, and index persistence."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any


def sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def build_artifact_payload(repo_dir: Path, version: str, commit: str, branch: str) -> bytes:
    app_file = repo_dir / "app.txt"
    app_content = app_file.read_text(encoding="utf-8") if app_file.exists() else ""
    body = f"version={version}\ncommit={commit}\nbranch={branch}\n---\n{app_content}"
    return body.encode("utf-8")


def write_release_files(
    release_dir: Path,
    *,
    version: str,
    commit: str,
    branch: str,
    payload: bytes,
) -> dict[str, Any]:
    ver_dir = release_dir / "releases" / version
    ver_dir.mkdir(parents=True, exist_ok=True)
    artifact_path = ver_dir / "artifact.txt"
    artifact_path.write_bytes(payload)
    digest = sha256_file(artifact_path)

    manifest = {
        "version": version,
        "commit": commit,
        "branch": branch,
        "artifact_sha256": digest,
        "status": "PUBLISHED",
    }
    (ver_dir / "manifest.json").write_text(json.dumps(manifest, indent=2, sort_keys=True), encoding="utf-8")
    return manifest


def load_index(release_dir: Path) -> dict[str, Any]:
    index_path = release_dir / "index.json"
    if not index_path.exists():
        return {"active_version": None, "releases": []}
    return json.loads(index_path.read_text(encoding="utf-8"))


def save_index(release_dir: Path, index_data: dict[str, Any]) -> None:
    release_dir.mkdir(parents=True, exist_ok=True)
    (release_dir / "index.json").write_text(
        json.dumps(index_data, indent=2, sort_keys=True),
        encoding="utf-8",
    )


def write_latest(release_dir: Path, manifest: dict[str, Any]) -> None:
    release_dir.mkdir(parents=True, exist_ok=True)
    latest = {
        "version": manifest["version"],
        "commit": manifest["commit"],
        "artifact_sha256": manifest["artifact_sha256"],
    }
    (release_dir / "latest.json").write_text(json.dumps(latest, indent=2, sort_keys=True), encoding="utf-8")
