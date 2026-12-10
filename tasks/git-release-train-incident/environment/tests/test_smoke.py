"""Basic happy-path smoke test for release_train."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys


def _git(cwd: Path, *args: str) -> str:
    proc = subprocess.run(
        ["git", *args],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout.strip()


def _cli(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "release_train.cli", *args],
        capture_output=True,
        text=True,
        check=check,
        env=dict(os.environ),
    )


def test_happy_path_publish_and_integrity(tmp_path: Path) -> None:
    origin = tmp_path / "origin.git"
    work = tmp_path / "work"
    rel_dir = tmp_path / "releases_out"

    _git(tmp_path, "init", "--bare", str(origin))
    _git(tmp_path, "clone", str(origin), str(work))
    _git(work, "config", "user.email", "ci@example.com")
    _git(work, "config", "user.name", "CI Bot")
    _git(work, "checkout", "-b", "main")

    (work / "app.txt").write_text("v0 baseline\n", encoding="utf-8")
    (work / "verify.py").write_text("import sys; sys.exit(0)\n", encoding="utf-8")
    _git(work, "add", ".")
    _git(work, "commit", "-m", "initial")
    _git(work, "push", "-u", "origin", "main")

    _git(work, "checkout", "-b", "rc/1.0.0")
    (work / "app.txt").write_text("v1.0.0 feature\n", encoding="utf-8")
    _git(work, "add", "app.txt")
    _git(work, "commit", "-m", "add feature 1.0.0")
    _git(work, "push", "-u", "origin", "rc/1.0.0")
    _git(work, "checkout", "main")

    res = _cli(
        "publish",
        "--repo-dir",
        str(work),
        "--release-dir",
        str(rel_dir),
        "--branch",
        "rc/1.0.0",
        "--version",
        "v1.0.0",
    )
    data = json.loads(res.stdout)
    assert data["version"] == "v1.0.0"
    assert data["status"] == "PUBLISHED"

    vi = _cli("verify-integrity", "--repo-dir", str(work), "--release-dir", str(rel_dir))
    vdata = json.loads(vi.stdout)
    assert vdata["ok"] is True
    assert vdata["errors"] == []
