"""Safe, non-destructive Git helpers for release-train operations."""
from __future__ import annotations

from pathlib import Path
import subprocess


class GitError(RuntimeError):
    """Raised when a Git command fails."""


class NonFastForwardPushError(GitError):
    """Raised when origin/main moved concurrently and push must rebase/re-merge."""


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


def cleanup_git_state(repo_dir: Path) -> int:
    """Clean stale .git/index.lock, aborted merges, and dirty untracked files."""
    cleaned = 0
    git_dir_proc = run_git(repo_dir, "rev-parse", "--git-dir", check=False)
    if git_dir_proc.returncode == 0:
        git_dir = Path(git_dir_proc.stdout.strip())
        if not git_dir.is_absolute():
            git_dir = (repo_dir / git_dir).resolve()
        for lock_name in ("index.lock", "HEAD.lock", "MERGE_HEAD.lock"):
            lp = git_dir / lock_name
            if lp.exists():
                try:
                    lp.unlink()
                    cleaned += 1
                except OSError:
                    pass
        if (git_dir / "MERGE_HEAD").exists():
            run_git(repo_dir, "merge", "--abort", check=False)
            cleaned += 1

    run_git(repo_dir, "reset", "--hard", check=False)
    run_git(repo_dir, "clean", "-fd", check=False)
    return cleaned


def fetch_origin(repo_dir: Path) -> None:
    run_git(repo_dir, "fetch", "origin", "--tags", "--prune")


def head_sha(repo_dir: Path) -> str:
    return run_git(repo_dir, "rev-parse", "HEAD").stdout.strip()


def ref_sha(repo_dir: Path, ref: str) -> str | None:
    proc = run_git(repo_dir, "rev-parse", "--verify", ref, check=False)
    if proc.returncode != 0:
        return None
    return proc.stdout.strip()


def is_ancestor(repo_dir: Path, ancestor: str, descendant: str) -> bool:
    proc = run_git(repo_dir, "merge-base", "--is-ancestor", ancestor, descendant, check=False)
    return proc.returncode == 0


def checkout_main(repo_dir: Path) -> None:
    run_git(repo_dir, "checkout", "-f", "main")
    run_git(repo_dir, "reset", "--hard", "origin/main")
    run_git(repo_dir, "clean", "-fd")


def merge_branch(repo_dir: Path, branch: str) -> str:
    proc = run_git(
        repo_dir,
        "merge",
        "--no-ff",
        f"origin/{branch}",
        "-m",
        f"Merge {branch} for release",
        check=False,
    )
    if proc.returncode != 0:
        run_git(repo_dir, "merge", "--abort", check=False)
        run_git(repo_dir, "reset", "--hard", "origin/main", check=False)
        run_git(repo_dir, "clean", "-fd", check=False)
        raise GitError(f"merge conflict integrating origin/{branch}: {proc.stderr.strip() or proc.stdout.strip()}")
    return head_sha(repo_dir)


def create_annotated_tag(repo_dir: Path, version: str, commit: str) -> None:
    # Delete only an unpushed local tag before recreating for a retry
    run_git(repo_dir, "tag", "-d", version, check=False)
    run_git(repo_dir, "tag", "-a", version, commit, "-m", f"Release {version}")


def delete_local_tag(repo_dir: Path, version: str) -> None:
    run_git(repo_dir, "tag", "-d", version, check=False)


def push_main_and_tag(repo_dir: Path, version: str) -> None:
    """Fast-forward push main and tag atomically without --force."""
    proc = run_git(
        repo_dir,
        "push",
        "--atomic",
        "origin",
        "main",
        f"refs/tags/{version}",
        check=False,
    )
    if proc.returncode == 0:
        return
    combined = (proc.stderr + "\n" + proc.stdout).lower()
    if any(tok in combined for tok in ("non-fast-forward", "fetch first", "rejected", "cannot lock ref")):
        raise NonFastForwardPushError(proc.stderr.strip() or proc.stdout.strip())
    raise GitError(f"git push failed: {proc.stderr.strip() or proc.stdout.strip()}")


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
