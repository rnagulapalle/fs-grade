"""Git repository helpers for release-train operations."""
from __future__ import annotations

from pathlib import Path
import subprocess


class GitError(RuntimeError):
    """Raised when a Git command fails."""


def run_git(repo_dir: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(
        ["git", *args],
        cwd=repo_dir,
        capture_output=True,
        text=True,
    )
    if check and proc.returncode != 0:
        raise GitError(f"git {' '.join(args)} failed (rc={proc.returncode}): {proc.stderr.strip()}")
    return proc


def fetch_origin(repo_dir: Path) -> None:
    run_git(repo_dir, "fetch", "origin", "--tags")


def head_sha(repo_dir: Path) -> str:
    return run_git(repo_dir, "rev-parse", "HEAD").stdout.strip()


def ref_sha(repo_dir: Path, ref: str) -> str | None:
    proc = run_git(repo_dir, "rev-parse", "--verify", ref, check=False)
    if proc.returncode != 0:
        return None
    return proc.stdout.strip()


def checkout_main(repo_dir: Path) -> None:
    run_git(repo_dir, "checkout", "main")
    run_git(repo_dir, "reset", "--hard", "origin/main")


def merge_branch(repo_dir: Path, branch: str) -> str:
    run_git(repo_dir, "merge", "--no-ff", f"origin/{branch}", "-m", f"Merge {branch} for release")
    return head_sha(repo_dir)


def tag_commit(repo_dir: Path, version: str, commit: str) -> None:
    run_git(repo_dir, "tag", "-f", version, commit)


def push_release(repo_dir: Path, version: str) -> None:
    run_git(repo_dir, "push", "--force", "origin", "main")
    run_git(repo_dir, "push", "--force", "origin", f"refs/tags/{version}")


def remote_tags(repo_dir: Path) -> dict[str, str]:
    proc = run_git(repo_dir, "ls-remote", "--tags", "origin", check=False)
    tags: dict[str, str] = {}
    if proc.returncode != 0:
        return tags
    for line in proc.stdout.splitlines():
        parts = line.strip().split()
        if len(parts) != 2:
            continue
        sha, ref = parts
        if ref.endswith("^{}"):
            name = ref[len("refs/tags/") : -3]
            tags[name] = sha
        elif ref.startswith("refs/tags/"):
            name = ref[len("refs/tags/") :]
            tags.setdefault(name, sha)
    return tags
