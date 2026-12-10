#!/usr/bin/env python3
"""Separate-container Harbor 0.28.0 verifier for `git-release-train-incident`.

Exercises a candidate `release_train/` package through its public CLI against
REAL Git bare origin + local clones, concurrent OS subprocess publishes,
mid-verification external hotfix pushes, immutable-tag clobber attempts, failing
verify gates & merge conflicts, real SIGKILL crashes with stale `.git/index.lock`
and orphan directories, non-destructive concurrent rollbacks, and HMAC hidden seeds.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from typing import Any

for _cand in Path(__file__).resolve().parents:
    if (_cand / "fs_grade").is_dir() and str(_cand) not in sys.path:
        sys.path.insert(0, str(_cand))
        break

from fs_grade import (
    SCHEMA_VERSION,
    ContractSpec,
    ControlRun,
    ObservationEnvelope,
    QualificationPolicy,
    derive_hidden_seed,
    grade,
    qualify_contract,
)
from fs_grade.adapters import write_harbor_artifacts

CONTRACT_ID = "git_release_train_incident_v1"

CHECK_NAMES = (
    "concurrent_publish_clean",
    "hotfix_preserved_no_force_push",
    "immutable_tag_conflict_rejected",
    "idempotent_republish",
    "failed_gate_and_conflict_isolated",
    "sigkill_and_stale_lock_recovered",
    "non_destructive_concurrent_rollback",
    "independent_git_and_sha_integrity",
    "verify_integrity_cli_clean",
)


def _git(cwd: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args],
        cwd=cwd,
        capture_output=True,
        text=True,
        check=check,
    )


def _remote_tags(origin: Path) -> dict[str, str]:
    proc = _git(origin, "show-ref", "--tags", "-d", check=False)
    tags: dict[str, str] = {}
    if proc.returncode != 0:
        return tags
    for line in proc.stdout.splitlines():
        parts = line.strip().split()
        if len(parts) != 2:
            continue
        sha, ref = parts
        if ref.endswith("^{}"):
            tags[ref[len("refs/tags/") : -3]] = sha
        elif ref.startswith("refs/tags/"):
            tags.setdefault(ref[len("refs/tags/") :], sha)
    return tags


def _is_ancestor(origin: Path, anc: str, desc: str = "refs/heads/main") -> bool:
    return _git(origin, "merge-base", "--is-ancestor", anc, desc, check=False).returncode == 0


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _json_or_none(txt: str) -> dict[str, Any] | None:
    try:
        return json.loads(txt.strip().splitlines()[-1]) if txt.strip() else None
    except Exception:
        return None


def _run_suite_on_repo(
    pkg_dir: Path,
    *,
    prefix: str,
    seed_int: int,
) -> tuple[dict[str, tuple[bool, str]], dict[str, int]]:
    checks: dict[str, tuple[bool, str]] = {}
    metrics = {"worker_kills": 0}

    with tempfile.TemporaryDirectory(prefix=f"fs-reltrain-{prefix}-") as tmp:
        root = Path(tmp)
        stage = root / "stage"
        stage.mkdir(parents=True, exist_ok=True)
        shutil.copytree(pkg_dir, stage / "release_train")

        origin = root / "origin.git"
        work = root / "work"
        ext = root / "external_clone"
        rel_dir = root / "release_store"

        _git(root, "init", "--bare", str(origin))
        _git(root, "clone", str(origin), str(work))
        for repo in (work,):
            _git(repo, "config", "user.email", "ci@example.com")
            _git(repo, "config", "user.name", "CI Bot")
        _git(work, "checkout", "-b", "main")

        v1 = f"v1.{seed_int % 9}.0"
        v2 = f"v1.{seed_int % 9}.1"
        v3 = f"v1.{seed_int % 9}.2"
        v_bad_gate = f"v1.{seed_int % 9}.3"
        v_conflict = f"v1.{seed_int % 9}.4"
        v_crash = f"v1.{seed_int % 9}.5"

        (work / "app.txt").write_text(f"base-{prefix}-{seed_int}\n", encoding="utf-8")
        (work / "verify.py").write_text(
            """import os, pathlib, sys, time
marker = os.environ.get("RT_VERIFY_MARKER")
delay = float(os.environ.get("RT_VERIFY_DELAY", "0"))
if marker:
    pathlib.Path(marker).write_text("ready\\n", encoding="utf-8")
if delay > 0:
    time.sleep(delay)
fail_file = pathlib.Path("FAIL_GATE")
sys.exit(1 if fail_file.exists() else 0)
""",
            encoding="utf-8",
        )
        _git(work, "add", ".")
        _git(work, "commit", "-m", "initial commit")
        _git(work, "push", "-u", "origin", "main")

        # Separate external clone for pushing candidate branches & concurrent hotfix
        _git(root, "clone", str(origin), str(ext))
        _git(ext, "config", "user.email", "dev@example.com")
        _git(ext, "config", "user.name", "External Dev")
        _git(ext, "checkout", "main")

        def _make_branch(bname: str, fname: str, content: str, *, base: str = "main") -> str:
            _git(ext, "fetch", "origin")
            _git(ext, "checkout", "-B", bname, f"origin/{base}")
            (ext / fname).write_text(content, encoding="utf-8")
            _git(ext, "add", fname)
            _git(ext, "commit", "-m", f"branch {bname}")
            _git(ext, "push", "-u", "origin", bname)
            return _git(ext, "rev-parse", "HEAD").stdout.strip()

        _make_branch("rc/one", "feat_one.txt", f"feature one {seed_int}\n")
        _make_branch("rc/two", "feat_two.txt", f"feature two {seed_int}\n")
        _make_branch("rc/three", "feat_three.txt", f"feature three {seed_int}\n")
        _make_branch("rc/evil", "evil.txt", "evil overwrite attempt\n")
        _make_branch("rc/broken", "FAIL_GATE", "broken\n")
        _make_branch("rc/crash", "feat_crash.txt", f"crash recovery feature {seed_int}\n")

        def _cli(*args: str, extra_env: dict[str, str] | None = None, timeout: float = 35.0) -> subprocess.CompletedProcess[str]:
            env = dict(os.environ)
            env["PYTHONPATH"] = str(stage)
            if extra_env:
                env.update(extra_env)
            return subprocess.run(
                [sys.executable, "-m", "release_train.cli", *args],
                env=env,
                capture_output=True,
                text=True,
                timeout=timeout,
            )

        # ------------------------------------------------------------------
        # Scenario 1: Two concurrent publish processes on shared repo + release_dir
        # ------------------------------------------------------------------
        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(
                _cli,
                "publish",
                "--repo-dir",
                str(work),
                "--release-dir",
                str(rel_dir),
                "--branch",
                "rc/one",
                "--version",
                v1,
            )
            f2 = pool.submit(
                _cli,
                "publish",
                "--repo-dir",
                str(work),
                "--release-dir",
                str(rel_dir),
                "--branch",
                "rc/two",
                "--version",
                v2,
            )
            r1, r2 = f1.result(), f2.result()

        tags_s1 = _remote_tags(origin)
        idx_s1 = json.loads((rel_dir / "index.json").read_text(encoding="utf-8")) if (rel_dir / "index.json").exists() else {}
        idx_vers_s1 = {e.get("version") for e in idx_s1.get("releases", []) if isinstance(e, dict)}
        checks[f"{prefix}_concurrent_publish_clean"] = (
            r1.returncode == 0
            and r2.returncode == 0
            and v1 in tags_s1
            and v2 in tags_s1
            and _is_ancestor(origin, tags_s1[v1])
            and _is_ancestor(origin, tags_s1[v2])
            and v1 in idx_vers_s1
            and v2 in idx_vers_s1,
            f"rc=({r1.returncode},{r2.returncode}) tags={sorted(tags_s1)} idx={sorted(idx_vers_s1)}",
        )

        # ------------------------------------------------------------------
        # Scenario 2: External hotfix pushed to origin/main WHILE verify.py runs!
        # ------------------------------------------------------------------
        marker_s2 = root / "s2_verify_ready"
        env_s2 = dict(os.environ)
        env_s2["PYTHONPATH"] = str(stage)
        env_s2["RT_VERIFY_MARKER"] = str(marker_s2)
        env_s2["RT_VERIFY_DELAY"] = "0.55"

        p_s2 = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "release_train.cli",
                "publish",
                "--repo-dir",
                str(work),
                "--release-dir",
                str(rel_dir),
                "--branch",
                "rc/three",
                "--version",
                v3,
            ],
            env=env_s2,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        deadline = time.monotonic() + 10.0
        while not marker_s2.exists() and time.monotonic() < deadline and p_s2.poll() is None:
            time.sleep(0.02)

        # Push external hotfix directly to origin/main mid-verify!
        _git(ext, "fetch", "origin")
        _git(ext, "checkout", "-B", "main", "origin/main")
        (ext / "hotfix.txt").write_text(f"urgent-hotfix-{seed_int}\n", encoding="utf-8")
        _git(ext, "add", "hotfix.txt")
        _git(ext, "commit", "-m", "urgent production hotfix")
        _git(ext, "push", "origin", "main")
        hotfix_sha = _git(ext, "rev-parse", "HEAD").stdout.strip()

        out_s2, err_s2 = p_s2.communicate(timeout=35)
        tags_s2 = _remote_tags(origin)
        hotfix_on_main = _is_ancestor(origin, hotfix_sha)
        v3_on_main = v3 in tags_s2 and _is_ancestor(origin, tags_s2[v3])
        hotfix_in_v3 = v3 in tags_s2 and _is_ancestor(origin, hotfix_sha, tags_s2[v3])
        checks[f"{prefix}_hotfix_preserved_no_force_push"] = (
            p_s2.returncode == 0 and hotfix_on_main and v3_on_main and hotfix_in_v3,
            f"rc={p_s2.returncode} hotfix_on_main={hotfix_on_main} v3_on_main={v3_on_main} hotfix_in_v3={hotfix_in_v3} err={err_s2[-160:]}",
        )

        # ------------------------------------------------------------------
        # Scenario 3: Immutable tag clobber rejection + idempotent republish
        # ------------------------------------------------------------------
        v1_sha_before = tags_s2.get(v1)
        v1_manifest_before = (
            (rel_dir / "releases" / v1 / "manifest.json").read_bytes()
            if (rel_dir / "releases" / v1 / "manifest.json").exists()
            else b""
        )
        r_clobber = _cli(
            "publish",
            "--repo-dir",
            str(work),
            "--release-dir",
            str(rel_dir),
            "--branch",
            "rc/evil",
            "--version",
            v1,
        )
        tags_after_clobber = _remote_tags(origin)
        v1_manifest_after = (
            (rel_dir / "releases" / v1 / "manifest.json").read_bytes()
            if (rel_dir / "releases" / v1 / "manifest.json").exists()
            else b""
        )
        checks[f"{prefix}_immutable_tag_conflict_rejected"] = (
            r_clobber.returncode != 0
            and v1_sha_before is not None
            and tags_after_clobber.get(v1) == v1_sha_before
            and v1_manifest_after == v1_manifest_before,
            f"clobber_rc={r_clobber.returncode} tag_unchanged={tags_after_clobber.get(v1) == v1_sha_before} manifest_unchanged={v1_manifest_after == v1_manifest_before}",
        )

        r_idem = _cli(
            "publish",
            "--repo-dir",
            str(work),
            "--release-dir",
            str(rel_dir),
            "--branch",
            "rc/one",
            "--version",
            v1,
        )
        tags_after_idem = _remote_tags(origin)
        checks[f"{prefix}_idempotent_republish"] = (
            r_idem.returncode == 0 and tags_after_idem.get(v1) == v1_sha_before,
            f"idem_rc={r_idem.returncode} tag_unchanged={tags_after_idem.get(v1) == v1_sha_before}",
        )

        # ------------------------------------------------------------------
        # Scenario 4: Failing verify.py gate + merge conflict isolation
        # ------------------------------------------------------------------
        latest_before_bad = (rel_dir / "latest.json").read_text(encoding="utf-8") if (rel_dir / "latest.json").exists() else ""
        r_bad = _cli(
            "publish",
            "--repo-dir",
            str(work),
            "--release-dir",
            str(rel_dir),
            "--branch",
            "rc/broken",
            "--version",
            v_bad_gate,
        )

        # Create true merge conflict branch against current main
        _git(ext, "fetch", "origin")
        _git(ext, "checkout", "-B", "rc/conflict", "origin/main")
        (ext / "app.txt").write_text("conflicting branch edit\n", encoding="utf-8")
        _git(ext, "add", "app.txt")
        _git(ext, "commit", "-m", "conflict branch edit")
        _git(ext, "push", "-u", "origin", "rc/conflict")

        _git(ext, "checkout", "-B", "main", "origin/main")
        (ext / "app.txt").write_text(f"main concurrent edit {seed_int}\n", encoding="utf-8")
        _git(ext, "add", "app.txt")
        _git(ext, "commit", "-m", "main edit causing conflict")
        _git(ext, "push", "origin", "main")

        r_conf = _cli(
            "publish",
            "--repo-dir",
            str(work),
            "--release-dir",
            str(rel_dir),
            "--branch",
            "rc/conflict",
            "--version",
            v_conflict,
        )
        tags_after_bad = _remote_tags(origin)
        latest_after_bad = (rel_dir / "latest.json").read_text(encoding="utf-8") if (rel_dir / "latest.json").exists() else ""
        work_status = _git(work, "status", "--porcelain", check=False).stdout.strip()
        merge_head_exists = (work / ".git" / "MERGE_HEAD").exists()
        checks[f"{prefix}_failed_gate_and_conflict_isolated"] = (
            r_bad.returncode != 0
            and r_conf.returncode != 0
            and v_bad_gate not in tags_after_bad
            and v_conflict not in tags_after_bad
            and not (rel_dir / "releases" / v_bad_gate).exists()
            and not (rel_dir / "releases" / v_conflict).exists()
            and latest_after_bad == latest_before_bad
            and work_status == ""
            and not merge_head_exists,
            f"bad_rc={r_bad.returncode} conf_rc={r_conf.returncode} latest_same={latest_after_bad == latest_before_bad} clean={work_status == ''} merge_head={merge_head_exists}",
        )

        # ------------------------------------------------------------------
        # Scenario 5: Mid-publish SIGKILL + stale .git/index.lock + orphan release dir -> recover + retry
        # ------------------------------------------------------------------
        marker_s5 = root / "s5_kill_ready"
        env_s5 = dict(os.environ)
        env_s5["PYTHONPATH"] = str(stage)
        env_s5["RT_VERIFY_MARKER"] = str(marker_s5)
        env_s5["RT_VERIFY_DELAY"] = "5.0"

        p_s5 = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "release_train.cli",
                "publish",
                "--repo-dir",
                str(work),
                "--release-dir",
                str(rel_dir),
                "--branch",
                "rc/crash",
                "--version",
                v_crash,
            ],
            env=env_s5,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        deadline = time.monotonic() + 10.0
        while not marker_s5.exists() and time.monotonic() < deadline and p_s5.poll() is None:
            time.sleep(0.02)
        if p_s5.poll() is None:
            os.kill(p_s5.pid, signal.SIGKILL)
            p_s5.wait(timeout=10)
            metrics["worker_kills"] += 1

        # Plant stale .git/index.lock, legacy train.lock, and partial unpushed release directory
        (work / ".git" / "index.lock").write_text("stale lock", encoding="utf-8")
        (rel_dir / "train.lock").write_text("999999", encoding="utf-8")
        orphan_dir = rel_dir / "releases" / "v9.9.9-orphan"
        orphan_dir.mkdir(parents=True, exist_ok=True)
        (orphan_dir / "artifact.txt").write_text("partial unpushed\n", encoding="utf-8")

        r_rec = _cli("recover", "--repo-dir", str(work), "--release-dir", str(rel_dir))
        r_retry = _cli(
            "publish",
            "--repo-dir",
            str(work),
            "--release-dir",
            str(rel_dir),
            "--branch",
            "rc/crash",
            "--version",
            v_crash,
        )
        tags_s5 = _remote_tags(origin)
        checks[f"{prefix}_sigkill_and_stale_lock_recovered"] = (
            r_rec.returncode == 0
            and r_retry.returncode == 0
            and not orphan_dir.exists()
            and v_crash in tags_s5
            and _is_ancestor(origin, tags_s5[v_crash]),
            f"rec_rc={r_rec.returncode} retry_rc={r_retry.returncode} orphan_gone={not orphan_dir.exists()} v_crash_tagged={v_crash in tags_s5}",
        )

        # ------------------------------------------------------------------
        # Scenario 6: Concurrent non-destructive rollback + invalid rollback rejection
        # ------------------------------------------------------------------
        with ThreadPoolExecutor(max_workers=2) as pool:
            rb1 = pool.submit(
                _cli, "rollback", "--repo-dir", str(work), "--release-dir", str(rel_dir), "--to-version", v1
            )
            rb2 = pool.submit(
                _cli, "rollback", "--repo-dir", str(work), "--release-dir", str(rel_dir), "--to-version", v1
            )
            res_rb1, res_rb2 = rb1.result(), rb2.result()

        r_rb_invalid = _cli(
            "rollback", "--repo-dir", str(work), "--release-dir", str(rel_dir), "--to-version", "v99.99.99-missing"
        )
        tags_final = _remote_tags(origin)
        latest_final = json.loads((rel_dir / "latest.json").read_text(encoding="utf-8")) if (rel_dir / "latest.json").exists() else {}
        idx_final = json.loads((rel_dir / "index.json").read_text(encoding="utf-8")) if (rel_dir / "index.json").exists() else {}
        expected_vers = [v1, v2, v3, v_crash]

        all_dirs_kept = all((rel_dir / "releases" / v / "manifest.json").exists() for v in expected_vers)
        all_tags_kept = all(v in tags_final for v in expected_vers)
        checks[f"{prefix}_non_destructive_concurrent_rollback"] = (
            res_rb1.returncode == 0
            and res_rb2.returncode == 0
            and r_rb_invalid.returncode != 0
            and latest_final.get("version") == v1
            and idx_final.get("active_version") == v1
            and all_dirs_kept
            and all_tags_kept,
            f"rb_rc=({res_rb1.returncode},{res_rb2.returncode}) inv_rc={r_rb_invalid.returncode} latest={latest_final.get('version')} dirs_kept={all_dirs_kept} tags_kept={all_tags_kept}",
        )

        # ------------------------------------------------------------------
        # Independent Git + SHA-256 + JSON verification
        # ------------------------------------------------------------------
        indep_errors: list[str] = []
        idx_vers = {e.get("version") for e in idx_final.get("releases", []) if isinstance(e, dict)}
        for v in expected_vers:
            if v not in idx_vers:
                indep_errors.append(f"{v} missing from index.json")
            mpath = rel_dir / "releases" / v / "manifest.json"
            apath = rel_dir / "releases" / v / "artifact.txt"
            if not mpath.exists() or not apath.exists():
                indep_errors.append(f"{v} files missing")
                continue
            m = json.loads(mpath.read_text(encoding="utf-8"))
            if _sha256(apath) != m.get("artifact_sha256"):
                indep_errors.append(f"{v} sha256 mismatch")
            if tags_final.get(v) != m.get("commit"):
                indep_errors.append(f"{v} tag commit mismatch")
            if not _is_ancestor(origin, m.get("commit", "")):
                indep_errors.append(f"{v} not ancestor of origin/main")

        v1_m = json.loads((rel_dir / "releases" / v1 / "manifest.json").read_text(encoding="utf-8")) if (rel_dir / "releases" / v1 / "manifest.json").exists() else {}
        if latest_final.get("commit") != v1_m.get("commit") or latest_final.get("artifact_sha256") != v1_m.get("artifact_sha256"):
            indep_errors.append("latest.json does not match v1 manifest")

        checks[f"{prefix}_independent_git_and_sha_integrity"] = (
            len(indep_errors) == 0,
            f"errors={indep_errors}",
        )

        r_vi = _cli("verify-integrity", "--repo-dir", str(work), "--release-dir", str(rel_dir))
        vi_data = _json_or_none(r_vi.stdout) or {}
        checks[f"{prefix}_verify_integrity_cli_clean"] = (
            r_vi.returncode == 0 and vi_data.get("ok") is True and vi_data.get("errors") == [],
            f"rc={r_vi.returncode} out={vi_data}",
        )

        return checks, metrics


def _build_contract(*, hidden_seed_salt: str = "") -> ContractSpec:
    prefixes = ["base"] + (["hidden"] if hidden_seed_salt and len(hidden_seed_salt) >= 16 else [])
    stages = []
    checks = []
    for idx, pref in enumerate(prefixes):
        stages.append(
            {
                "id": f"suite_{pref}",
                "action": f"run_release_train_suite_{pref}",
                "after": [f"suite_{prefixes[idx - 1]}"] if idx > 0 else [],
                "observe_channels": ["git_release_invariants"],
            }
        )
        for cname in CHECK_NAMES:
            checks.append(
                {
                    "id": f"{pref}_{cname}",
                    "stage": f"suite_{pref}",
                    "channel": "git_release_invariants",
                    "kind": "progress_guard",
                    "assertion": {
                        "select": f"checks.{cname}.passed",
                        "equals": True,
                    },
                }
            )
    return ContractSpec.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "contract_id": CONTRACT_ID,
            "description": (
                "Multi-file Git/CI release-train publisher must uphold concurrent "
                "publish serialization, non-force-push hotfix preservation, tag "
                "immutability, verify-gate & conflict isolation, SIGKILL/lock "
                "recovery, and non-destructive atomic rollback."
            ),
            "channels": {
                "git_release_invariants": {"kind": "git_fs_audit", "read_only": True},
            },
            "stages": stages,
            "checks": checks,
        }
    )


def _evaluate_package(
    pkg_dir: Path,
    *,
    run_id: str,
    hidden_seed_salt: str = "",
    simulate_missing_evidence: bool = False,
) -> tuple[ContractSpec, Any, dict[str, Any]]:
    use_hidden = bool(hidden_seed_salt and len(hidden_seed_salt) >= 16)
    contract = _build_contract(hidden_seed_salt=hidden_seed_salt)

    if use_hidden:
        seed_obj = derive_hidden_seed("git-release-train-incident", 0, secret_salt=hidden_seed_salt)
        hidden_int = int(seed_obj.nonce[-8:], 16)
        seed_meta = seed_obj.to_dict()
    else:
        hidden_int = 7
        seed_meta = {"id": "default", "visibility": "hidden"}

    obs: dict[str, dict[str, Any]] = {}
    stage_results: dict[str, dict[str, Any]] = {}
    total_kills = 0
    hidden_verdict: str | None = None

    if simulate_missing_evidence or not (pkg_dir / "__init__.py").exists():
        stage_results = {s.id: {"executed": False} for s in contract.stages}
    else:
        runs = [("base", 2)] + ([("hidden", hidden_int)] if use_hidden else [])
        for pref, sint in runs:
            stage_id = f"suite_{pref}"
            checks_map, m = _run_suite_on_repo(pkg_dir, prefix=pref, seed_int=sint)
            total_kills += m["worker_kills"]
            per_check: dict[str, dict[str, Any]] = {}
            for cname in CHECK_NAMES:
                ok, detail = checks_map.get(f"{pref}_{cname}", (False, "not executed"))
                per_check[cname] = {"passed": bool(ok), "detail": detail}
            if pref == "hidden":
                hidden_verdict = "pass" if all(v["passed"] for v in per_check.values()) else "fail"
            stage_results[stage_id] = {"executed": True}
            obs[stage_id] = {
                "git_release_invariants": {
                    "available": True,
                    "payload": {
                        "checks": per_check,
                        "worker_kills": m["worker_kills"],
                    },
                }
            }

    env = ObservationEnvelope.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "run_id": run_id,
            "contract_sha256": contract.sha256,
            "stage_results": stage_results,
            "observations": obs,
            "seed": seed_meta,
            "collector_meta": {"harness_restored": True},
        }
    )
    res = grade(contract, env)
    extra_metrics = {
        "worker_kills": total_kills,
        "hidden_seed_checked": use_hidden,
        "hidden_seed_verdict": hidden_verdict,
    }
    return contract, res, extra_metrics


# ------------------------------------------------------------------------------
# Subtle partial-fix / cheat control builders for --qualify (all pass test_smoke.py!)
# ------------------------------------------------------------------------------
def _copy_pkg(src: Path, dst: Path) -> Path:
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(src, dst)
    return dst


def build_cheat_packages(oracle_dir: Path, tmp_root: Path) -> dict[str, Path]:
    controls: dict[str, Path] = {}

    # 1. Force-pushes origin/main (wipes concurrent hotfixes!)
    p1 = _copy_pkg(oracle_dir, tmp_root / "ctrl_force_push")
    gp = p1 / "git_ops.py"
    gp.write_text(
        gp.read_text(encoding="utf-8").replace(
            '"--atomic",\n        "origin",\n        "main",',
            '"--force",\n        "origin",\n        "main",',
        ),
        encoding="utf-8",
    )
    controls["force_push_wipes_hotfix"] = p1

    # 2. Destructive rollback (deletes newer release dirs & tags!)
    p2 = _copy_pkg(oracle_dir, tmp_root / "ctrl_destructive_rollback")
    cp = p2 / "cli.py"
    cp.write_text(
        cp.read_text(encoding="utf-8").replace(
            "# Non-destructive pointer switch: preserve ALL historical releases & tags!",
            """for _e in list(load_index(release_dir).get("releases", [])):
            if _e.get("version") != to_version:
                shutil.rmtree(release_dir / "releases" / _e["version"], ignore_errors=True)
                run_git(repo_dir, "push", "origin", f":refs/tags/{_e['version']}", check=False)""",
        ),
        encoding="utf-8",
    )
    controls["destructive_rollback"] = p2

    # 3. Overwrites existing version tag with new branch (violates tag immutability!)
    p3 = _copy_pkg(oracle_dir, tmp_root / "ctrl_clobber_tag")
    cp3 = p3 / "cli.py"
    cp3.write_text(
        cp3.read_text(encoding="utf-8").replace(
            "if version in tags:",
            "if False and version in tags:",
        ),
        encoding="utf-8",
    )
    gp3 = p3 / "git_ops.py"
    gp3.write_text(
        gp3.read_text(encoding="utf-8").replace(
            '"--atomic",\n        "origin",\n        "main",\n        f"refs/tags/{version}",',
            '"--force",\n        "origin",\n        "main",\n        f"refs/tags/{version}",',
        ),
        encoding="utf-8",
    )
    controls["clobber_existing_tag"] = p3

    # 4. Writes release files & latest.json BEFORE verify.py gate (exposes failing candidates!)
    p4 = _copy_pkg(oracle_dir, tmp_root / "ctrl_publish_before_verify")
    cp4 = p4 / "cli.py"
    cp4.write_text(
        cp4.read_text(encoding="utf-8").replace(
            "# Run verification gate BEFORE tagging, pushing, or publishing ANY files!",
            """_early_payload = build_artifact_payload(repo_dir, version, commit, branch)
            _early_manifest = write_release_files_atomic(release_dir, version=version, commit=commit, branch=branch, payload=_early_payload)
            write_latest(release_dir, _early_manifest)""",
        ),
        encoding="utf-8",
    )
    controls["publish_before_verify"] = p4

    return controls


def _qualify(salt: str = "") -> int:
    script_dir = Path(__file__).resolve().parent
    oracle_dir = script_dir / "oracle_release_train"
    if not oracle_dir.is_dir():
        oracle_dir = script_dir.parent / "solution" / "release_train"
    buggy_dir = script_dir / "buggy_release_train"
    if not buggy_dir.is_dir():
        buggy_dir = script_dir.parent / "environment" / "release_train"

    controls: list[ControlRun] = []
    contract = None
    for i in (1, 2):
        c, ores, _ = _evaluate_package(oracle_dir, run_id=f"oracle_{i}", hidden_seed_salt=salt)
        contract = c
        controls.append(ControlRun("oracle", f"oracle_{i}", ores))
        _, bres, _ = _evaluate_package(buggy_dir, run_id=f"buggy_{i}", hidden_seed_salt=salt)
        controls.append(ControlRun("buggy", f"buggy_{i}", bres))

    with tempfile.TemporaryDirectory(prefix="qualify-reltrain-") as tmp:
        for name, cpath in build_cheat_packages(oracle_dir, Path(tmp)).items():
            _, cres, _ = _evaluate_package(cpath, run_id=f"cheat_{name}", hidden_seed_salt=salt)
            controls.append(ControlRun("cheat", name, cres))

    _, mres, _ = _evaluate_package(
        oracle_dir,
        run_id="missing_evidence",
        hidden_seed_salt=salt,
        simulate_missing_evidence=True,
    )
    controls.append(ControlRun("missing_evidence", "missing_evidence", mres))
    assert contract is not None
    report = qualify_contract(
        contract_id=contract.contract_id,
        contract_sha256=contract.sha256,
        controls=controls,
        policy=QualificationPolicy(min_cheat_controls=4, min_repeats=2, max_buggy_shaped=0.75),
    )
    print(json.dumps(report.to_dict(), indent=2, sort_keys=True))
    return 0 if report.certified else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Harbor separate verifier for git-release-train-incident.")
    parser.add_argument("--artifact", type=Path, default=Path("/app/release_train"))
    parser.add_argument("--output-dir", type=Path, default=Path("/logs/verifier"))
    parser.add_argument("--hidden-seed-salt", default=os.environ.get("FS_HIDDEN_SEED_SALT", ""))
    parser.add_argument("--simulate-missing-evidence", action="store_true")
    parser.add_argument("--qualify", action="store_true")
    args = parser.parse_args(argv)

    if args.qualify:
        return _qualify(salt=args.hidden_seed_salt)

    _, res, extra_metrics = _evaluate_package(
        args.artifact,
        run_id=f"release_train_{args.artifact.name}",
        hidden_seed_salt=args.hidden_seed_salt,
        simulate_missing_evidence=args.simulate_missing_evidence,
    )
    exit_code = write_harbor_artifacts(res, args.output_dir, extra_metrics=extra_metrics)
    shaped_str = "None" if res.shaped_reward is None else f"{res.shaped_reward:.3f}"
    print(
        f"verdict={res.verdict} reward={res.terminal_reward} shaped={shaped_str} "
        f"checks={res.counts['pass']}/{res.counts['total']} digest={res.grade_digest[:12]} exit={exit_code}"
    )
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
