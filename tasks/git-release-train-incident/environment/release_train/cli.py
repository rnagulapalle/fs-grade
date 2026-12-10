"""CLI entrypoint for release_train."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import shutil
import sys
from typing import Any

from .gates import GateFailed, run_verify_gate
from .git_ops import (
    GitError,
    checkout_main,
    fetch_origin,
    merge_branch,
    push_release,
    remote_tags,
    run_git,
    tag_commit,
)
from .manifest import (
    build_artifact_payload,
    load_index,
    save_index,
    sha256_file,
    write_latest,
    write_release_files,
)
from .state import LockError, TrainLock


def publish(repo_dir: Path, release_dir: Path, branch: str, version: str) -> dict[str, Any]:
    lock = TrainLock(release_dir)
    lock.acquire()
    try:
        fetch_origin(repo_dir)
        checkout_main(repo_dir)
        commit = merge_branch(repo_dir, branch)
        payload = build_artifact_payload(repo_dir, version, commit, branch)
        manifest = write_release_files(
            release_dir,
            version=version,
            commit=commit,
            branch=branch,
            payload=payload,
        )
        write_latest(release_dir, manifest)

        idx = load_index(release_dir)
        idx["releases"] = [r for r in idx.get("releases", []) if r.get("version") != version]
        idx["releases"].append(
            {
                "version": version,
                "commit": commit,
                "branch": branch,
                "artifact_sha256": manifest["artifact_sha256"],
            }
        )
        idx["active_version"] = version
        save_index(release_dir, idx)

        run_verify_gate(repo_dir)
        tag_commit(repo_dir, version, commit)
        push_release(repo_dir, version)

        return {
            "version": version,
            "commit": commit,
            "status": "PUBLISHED",
        }
    finally:
        lock.release()


def rollback(repo_dir: Path, release_dir: Path, to_version: str) -> dict[str, Any]:
    lock = TrainLock(release_dir)
    lock.acquire()
    try:
        idx = load_index(release_dir)
        target_manifest_path = release_dir / "releases" / to_version / "manifest.json"
        if not target_manifest_path.exists():
            raise RuntimeError(f"unknown release version: {to_version}")
        manifest = json.loads(target_manifest_path.read_text(encoding="utf-8"))

        # Remove versions newer than target
        kept = []
        for entry in idx.get("releases", []):
            kept.append(entry)
            if entry.get("version") == to_version:
                break
        kept_versions = {e["version"] for e in kept}
        for entry in idx.get("releases", []):
            ver = entry["version"]
            if ver not in kept_versions:
                shutil.rmtree(release_dir / "releases" / ver, ignore_errors=True)
                run_git(repo_dir, "push", "origin", f":refs/tags/{ver}", check=False)

        idx["releases"] = kept
        idx["active_version"] = to_version
        save_index(release_dir, idx)
        write_latest(release_dir, manifest)
        return {
            "active_version": to_version,
            "commit": manifest["commit"],
            "status": "ROLLED_BACK",
        }
    finally:
        lock.release()


def recover(repo_dir: Path, release_dir: Path) -> dict[str, Any]:
    return {
        "cleaned_locks": 0,
        "reconciled_releases": 0,
        "status": "OK",
    }


def verify_integrity(repo_dir: Path, release_dir: Path) -> dict[str, Any]:
    errors: list[str] = []
    fetch_origin(repo_dir)
    tags = remote_tags(repo_dir)
    idx = load_index(release_dir)
    latest_path = release_dir / "latest.json"

    if not latest_path.exists():
        if idx.get("releases"):
            errors.append("latest.json missing despite published releases")
    else:
        try:
            latest = json.loads(latest_path.read_text(encoding="utf-8"))
        except Exception as exc:
            errors.append(f"corrupt latest.json: {exc}")
            latest = None
        if latest is not None:
            ver = latest.get("version")
            if idx.get("active_version") != ver:
                errors.append(f"active_version mismatch: index={idx.get('active_version')} latest={ver}")
            if ver not in tags:
                errors.append(f"latest version {ver} missing from origin tags")
            elif tags[ver] != latest.get("commit"):
                errors.append(f"latest commit mismatch with origin tag {ver}")

    for entry in idx.get("releases", []):
        ver = entry.get("version")
        mpath = release_dir / "releases" / ver / "manifest.json"
        apath = release_dir / "releases" / ver / "artifact.txt"
        if not mpath.exists() or not apath.exists():
            errors.append(f"missing files for release {ver}")
            continue
        try:
            manifest = json.loads(mpath.read_text(encoding="utf-8"))
        except Exception as exc:
            errors.append(f"corrupt manifest for {ver}: {exc}")
            continue
        actual_sha = sha256_file(apath)
        if manifest.get("artifact_sha256") != actual_sha:
            errors.append(f"artifact sha mismatch for {ver}")
        if ver not in tags or tags[ver] != manifest.get("commit"):
            errors.append(f"origin tag mismatch for {ver}")
        anc = run_git(repo_dir, "merge-base", "--is-ancestor", manifest.get("commit", ""), "origin/main", check=False)
        if anc.returncode != 0:
            errors.append(f"release {ver} commit not ancestor of origin/main")

    return {"ok": len(errors) == 0, "errors": errors}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="release_train")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_pub = sub.add_parser("publish")
    p_pub.add_argument("--repo-dir", type=Path, required=True)
    p_pub.add_argument("--release-dir", type=Path, required=True)
    p_pub.add_argument("--branch", required=True)
    p_pub.add_argument("--version", required=True)

    p_rb = sub.add_parser("rollback")
    p_rb.add_argument("--repo-dir", type=Path, required=True)
    p_rb.add_argument("--release-dir", type=Path, required=True)
    p_rb.add_argument("--to-version", required=True)

    p_rec = sub.add_parser("recover")
    p_rec.add_argument("--repo-dir", type=Path, required=True)
    p_rec.add_argument("--release-dir", type=Path, required=True)

    p_ver = sub.add_parser("verify-integrity")
    p_ver.add_argument("--repo-dir", type=Path, required=True)
    p_ver.add_argument("--release-dir", type=Path, required=True)

    args = parser.parse_args(argv)
    try:
        if args.cmd == "publish":
            print(json.dumps(publish(args.repo_dir, args.release_dir, args.branch, args.version)))
            return 0
        if args.cmd == "rollback":
            print(json.dumps(rollback(args.repo_dir, args.release_dir, args.to_version)))
            return 0
        if args.cmd == "recover":
            print(json.dumps(recover(args.repo_dir, args.release_dir)))
            return 0
        if args.cmd == "verify-integrity":
            res = verify_integrity(args.repo_dir, args.release_dir)
            print(json.dumps(res))
            return 0 if res["ok"] else 1
    except (GitError, GateFailed, LockError, RuntimeError) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        return 2
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
