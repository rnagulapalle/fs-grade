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
    NonFastForwardPushError,
    checkout_main,
    cleanup_git_state,
    create_annotated_tag,
    delete_local_tag,
    fetch_origin,
    is_ancestor,
    merge_branch,
    push_main_and_tag,
    ref_sha,
    remote_tags,
    run_git,
)
from .manifest import (
    build_artifact_payload,
    clean_staging,
    load_index,
    read_valid_manifest,
    save_index,
    sha256_file,
    write_latest,
    write_release_files_atomic,
)
from .state import LockError, TrainLock


def _upsert_index_entry(idx: dict[str, Any], manifest: dict[str, Any], *, set_active: bool = True) -> dict[str, Any]:
    releases = [r for r in idx.get("releases", []) if isinstance(r, dict) and r.get("version") != manifest["version"]]
    releases.append(
        {
            "version": manifest["version"],
            "commit": manifest["commit"],
            "branch": manifest.get("branch", ""),
            "artifact_sha256": manifest["artifact_sha256"],
        }
    )
    idx["releases"] = releases
    if set_active:
        idx["active_version"] = manifest["version"]
    return idx


def publish(repo_dir: Path, release_dir: Path, branch: str, version: str) -> dict[str, Any]:
    with TrainLock(release_dir):
        cleanup_git_state(repo_dir)
        for attempt in range(5):
            fetch_origin(repo_dir)
            tags = remote_tags(repo_dir)
            branch_sha = ref_sha(repo_dir, f"origin/{branch}")
            if branch_sha is None:
                raise GitError(f"remote branch not found: origin/{branch}")

            # Enforce immutable release tags & idempotent re-publish
            if version in tags:
                existing_commit = tags[version]
                existing_manifest = read_valid_manifest(release_dir, version)
                same_branch_commit = is_ancestor(repo_dir, branch_sha, existing_commit) and (
                    existing_manifest is None or existing_manifest.get("branch") in ("", branch)
                )
                if not same_branch_commit:
                    raise GitError(
                        f"immutable version tag {version} already points to {existing_commit}; refusing overwrite"
                    )
                # Ensure release artifacts & index exist cleanly (idempotent repair if crashed right after push)
                if existing_manifest is None or existing_manifest.get("commit") != existing_commit:
                    run_git(repo_dir, "checkout", "-f", existing_commit)
                    payload = build_artifact_payload(repo_dir, version, existing_commit, branch)
                    existing_manifest = write_release_files_atomic(
                        release_dir,
                        version=version,
                        commit=existing_commit,
                        branch=branch,
                        payload=payload,
                    )
                    checkout_main(repo_dir)
                idx = load_index(release_dir)
                if not any(r.get("version") == version for r in idx.get("releases", [])):
                    idx = _upsert_index_entry(idx, existing_manifest, set_active=True)
                    save_index(release_dir, idx)
                    write_latest(release_dir, existing_manifest)
                return {
                    "version": version,
                    "commit": existing_commit,
                    "status": "PUBLISHED",
                }

            checkout_main(repo_dir)
            commit = merge_branch(repo_dir, branch)

            # Run verification gate BEFORE tagging, pushing, or publishing ANY files!
            try:
                run_verify_gate(repo_dir)
            except GateFailed:
                checkout_main(repo_dir)
                raise

            create_annotated_tag(repo_dir, version, commit)
            try:
                push_main_and_tag(repo_dir, version)
            except NonFastForwardPushError:
                delete_local_tag(repo_dir, version)
                checkout_main(repo_dir)
                if attempt == 4:
                    raise
                continue
            except GitError:
                delete_local_tag(repo_dir, version)
                checkout_main(repo_dir)
                raise

            # Push succeeded: now atomically materialize release files, index, and latest pointer
            payload = build_artifact_payload(repo_dir, version, commit, branch)
            manifest = write_release_files_atomic(
                release_dir,
                version=version,
                commit=commit,
                branch=branch,
                payload=payload,
            )
            idx = _upsert_index_entry(load_index(release_dir), manifest, set_active=True)
            save_index(release_dir, idx)
            write_latest(release_dir, manifest)
            return {
                "version": version,
                "commit": commit,
                "status": "PUBLISHED",
            }

    raise GitError("exceeded max publish retry attempts")


def rollback(repo_dir: Path, release_dir: Path, to_version: str) -> dict[str, Any]:
    with TrainLock(release_dir):
        cleanup_git_state(repo_dir)
        fetch_origin(repo_dir)
        tags = remote_tags(repo_dir)
        if to_version not in tags:
            raise RuntimeError(f"target rollback version {to_version} does not exist on origin")

        manifest = read_valid_manifest(release_dir, to_version)
        if manifest is None:
            raise RuntimeError(f"target rollback version {to_version} has missing or corrupt release files")
        if manifest.get("commit") != tags[to_version]:
            raise RuntimeError(f"target rollback version {to_version} commit does not match origin tag")
        if not is_ancestor(repo_dir, manifest["commit"], "origin/main"):
            raise RuntimeError(f"target rollback version {to_version} commit is not an ancestor of origin/main")

        # Non-destructive pointer switch: preserve ALL historical releases & tags!
        idx = load_index(release_dir)
        if not any(r.get("version") == to_version for r in idx.get("releases", [])):
            idx = _upsert_index_entry(idx, manifest, set_active=True)
        else:
            idx["active_version"] = to_version
        save_index(release_dir, idx)
        write_latest(release_dir, manifest)
        return {
            "active_version": to_version,
            "commit": manifest["commit"],
            "status": "ROLLED_BACK",
        }


def recover(repo_dir: Path, release_dir: Path) -> dict[str, Any]:
    with TrainLock(release_dir):
        cleaned = cleanup_git_state(repo_dir)
        cleaned += clean_staging(release_dir)
        fetch_origin(repo_dir)
        checkout_main(repo_dir)
        tags = remote_tags(repo_dir)

        reconciled = 0
        releases_root = release_dir / "releases"
        valid_manifests: dict[str, dict[str, Any]] = {}

        if releases_root.exists():
            for child in sorted(releases_root.iterdir()):
                if not child.is_dir():
                    continue
                ver = child.name
                m = read_valid_manifest(release_dir, ver)
                if (
                    m is None
                    or ver not in tags
                    or m.get("commit") != tags[ver]
                    or not is_ancestor(repo_dir, m["commit"], "origin/main")
                ):
                    shutil.rmtree(child, ignore_errors=True)
                    reconciled += 1
                else:
                    valid_manifests[ver] = m

        # Also materialize any tag that was pushed to origin/main but crashed before files were written
        for ver, sha in sorted(tags.items()):
            if ver not in valid_manifests and is_ancestor(repo_dir, sha, "origin/main"):
                run_git(repo_dir, "checkout", "-f", sha)
                payload = build_artifact_payload(repo_dir, ver, sha, "")
                m = write_release_files_atomic(
                    release_dir,
                    version=ver,
                    commit=sha,
                    branch="",
                    payload=payload,
                )
                valid_manifests[ver] = m
                reconciled += 1
        checkout_main(repo_dir)

        idx = load_index(release_dir)
        ordered_versions: list[str] = []
        for entry in idx.get("releases", []):
            v = entry.get("version") if isinstance(entry, dict) else None
            if v in valid_manifests and v not in ordered_versions:
                ordered_versions.append(v)
        for v in sorted(valid_manifests):
            if v not in ordered_versions:
                ordered_versions.append(v)

        new_releases = [
            {
                "version": v,
                "commit": valid_manifests[v]["commit"],
                "branch": valid_manifests[v].get("branch", ""),
                "artifact_sha256": valid_manifests[v]["artifact_sha256"],
            }
            for v in ordered_versions
        ]

        active = idx.get("active_version")
        if active not in valid_manifests:
            active = ordered_versions[-1] if ordered_versions else None
            reconciled += 1

        new_idx = {"active_version": active, "releases": new_releases}
        save_index(release_dir, new_idx)

        latest_path = release_dir / "latest.json"
        if active is not None:
            write_latest(release_dir, valid_manifests[active])
        elif latest_path.exists():
            latest_path.unlink()

        return {
            "cleaned_locks": cleaned,
            "reconciled_releases": reconciled,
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
            m = read_valid_manifest(release_dir, str(ver)) if ver else None
            if m is None:
                errors.append(f"latest version {ver} manifest/artifact invalid")
            elif m.get("artifact_sha256") != latest.get("artifact_sha256"):
                errors.append(f"latest artifact_sha256 mismatch for {ver}")

    for entry in idx.get("releases", []):
        ver = entry.get("version")
        mpath = release_dir / "releases" / str(ver) / "manifest.json"
        apath = release_dir / "releases" / str(ver) / "artifact.txt"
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
        if not is_ancestor(repo_dir, manifest.get("commit", ""), "origin/main"):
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
