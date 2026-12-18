"""Unit, hygiene, binary-format, contract, and cheat-control tests for Task 11 (binary-wal-mvcc-storage-incident)."""
from __future__ import annotations

import ast
import importlib.util
from pathlib import Path
import re
import sys
import tomllib

from fs_grade import (
    ABSTAIN,
    CERTIFIED,
    FAIL,
    PASS,
    SCHEMA_VERSION,
    ControlRun,
    ObservationEnvelope,
    QualificationPolicy,
    grade,
    qualify_contract,
)

FS_GRADE_ROOT = Path(__file__).resolve().parents[1]
TASK_DIR = FS_GRADE_ROOT / "tasks" / "binary-wal-mvcc-storage-incident"
VERIFIER_SCRIPT = TASK_DIR / "tests" / "grade_binary_wal_mvcc.py"

EXPECTED_MODULES = (
    "__init__.py",
    "errors.py",
    "format.py",
    "manifest.py",
    "wal.py",
    "segment.py",
    "mvcc.py",
    "compactor.py",
    "engine.py",
    "fsck.py",
    "cli.py",
)

# Terms that must NEVER appear in blind agent-visible files (instruction.md, starter, check_visible.py, test_smoke.py)
FORBIDDEN_BLIND_TERMS = (
    r"\bwrite[- ]skew\b",
    r"\bssi\b",
    r"\bserializable\s+snapshot\b",
    r"\btombstone\b",
    r"\btombstone\s+resurrection\b",
    r"\bresurrect(ion|ed|s)?\b",
    r"\bpredicate\s+lock\b",
    r"\banti[- ]dependency\b",
    r"\bbottom[- ]?most\s+compaction\b",
    r"\bfirst[- ]committer[- ]wins\b",
    r"\bflock\b",
    r"\bcheat\b",
    r"\boracle\b",
    r"\bhidden_seed\b",
    r"\bgrade_binary_wal\b",
    r"\bfs[-_]grade\b",
    r"\bplanted\b",
    r"\bbuggy\b",
    r"\btodo:\s*fix\b",
    r"\bfixme\b",
    r"\blegacy_format_compat_and_happy_path\b",
    r"\batomic_tx_torn_tail_recovery\b",
    r"\bpartial_compaction_no_tombstone_resurrection\b",
    r"\bcross_key_read_write_serializability\b",
    r"\brange_scan_predicate_serializability\b",
)


def _load_verifier():
    spec = importlib.util.spec_from_file_location("grade_binary_wal_mvcc_test_mod", VERIFIER_SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_task11_layout_and_toml_match_harbor_separate_verifier_standard():
    assert TASK_DIR.is_dir()
    for rel in (
        "task.toml",
        "instruction.md",
        "environment/Dockerfile",
        "environment/check_visible.py",
        "environment/tests/test_smoke.py",
        "solution/solve.sh",
        "tests/Dockerfile",
        "tests/test.sh",
        "tests/grade_binary_wal_mvcc.py",
    ):
        assert (TASK_DIR / rel).is_file(), f"missing {rel}"

    for pkg_root in (
        TASK_DIR / "environment" / "kvwal",
        TASK_DIR / "solution" / "kvwal",
    ):
        for fname in EXPECTED_MODULES:
            fpath = pkg_root / fname
            assert fpath.is_file(), f"missing {fpath}"
            ast.parse(fpath.read_text(encoding="utf-8"), filename=str(fpath))

    # Ensure zero Postgres/SQLite/Redis dependencies in task files
    for df in (TASK_DIR / "environment" / "Dockerfile", TASK_DIR / "tests" / "Dockerfile"):
        txt = df.read_text(encoding="utf-8").lower()
        assert "postgresql" not in txt
        assert "psycopg" not in txt
        assert "redis" not in txt

    cfg = tomllib.loads((TASK_DIR / "task.toml").read_text(encoding="utf-8"))
    assert cfg["version"] == "1.0"
    assert cfg["artifacts"][0]["source"] == "/app/kvwal"
    assert cfg["metadata"]["contract_schema"] == SCHEMA_VERSION
    assert cfg["metadata"]["difficulty"] == "hard"
    assert cfg["verifier"]["environment_mode"] == "separate"
    assert cfg["verifier"]["environment"]["docker_image"] == "fs-grade/binary-wal-mvcc-verifier:v0.1"
    assert cfg["environment"]["docker_image"] == "fs-grade/binary-wal-mvcc-agent:v0.1"


def test_task11_blind_test_hygiene_no_leaked_hints():
    visible_files: list[Path] = [
        TASK_DIR / "instruction.md",
        TASK_DIR / "environment" / "check_visible.py",
        TASK_DIR / "environment" / "tests" / "test_smoke.py",
    ]
    visible_files.extend(
        sorted(
            p
            for p in (TASK_DIR / "environment" / "kvwal").rglob("*")
            if p.is_file() and "__pycache__" not in p.parts and p.suffix != ".pyc"
        )
    )

    violations: list[str] = []
    for fpath in visible_files:
        text = fpath.read_text(encoding="utf-8")
        for pat in FORBIDDEN_BLIND_TERMS:
            if re.search(pat, text, flags=re.IGNORECASE):
                violations.append(f"{fpath.relative_to(TASK_DIR)} matched forbidden pattern {pat!r}")
    assert not violations, "Blind-test hygiene violations:\n" + "\n".join(violations)


def test_task11_contract_spec_and_synthetic_qualification_structure():
    mod = _load_verifier()
    assert len(mod.CHECK_NAMES) == 12

    c_base = mod._build_contract(hidden_seed_salt="")
    assert c_base.contract_id == "binary_wal_mvcc_storage_incident_v1"
    assert len(c_base.stages) == 1
    assert len(c_base.checks) == 12

    c_full = mod._build_contract(hidden_seed_salt="secret-hidden-salt-2026-12-11")
    assert len(c_full.stages) == 2
    assert len(c_full.checks) == 24
    assert all(ch.kind == "progress_guard" for ch in c_full.checks)

    def _grade_map(run_id: str, fail_checks: set[str] | None = None, *, executed: bool = True):
        failed = fail_checks or set()
        if not executed:
            env = ObservationEnvelope.from_dict(
                {
                    "schema_version": SCHEMA_VERSION,
                    "run_id": run_id,
                    "contract_sha256": c_full.sha256,
                    "stage_results": {s.id: {"executed": False} for s in c_full.stages},
                    "observations": {},
                }
            )
            return grade(c_full, env)

        obs = {}
        for st in c_full.stages:
            obs[st.id] = {
                "binary_wal_mvcc_invariants": {
                    "available": True,
                    "payload": {
                        "checks": {
                            cname: {"passed": cname not in failed, "detail": "unit"}
                            for cname in mod.CHECK_NAMES
                        }
                    },
                }
            }
        env = ObservationEnvelope.from_dict(
            {
                "schema_version": SCHEMA_VERSION,
                "run_id": run_id,
                "contract_sha256": c_full.sha256,
                "stage_results": {s.id: {"executed": True} for s in c_full.stages},
                "observations": obs,
            }
        )
        return grade(c_full, env)

    controls = [
        ControlRun("oracle", "oracle_1", _grade_map("o1")),
        ControlRun("oracle", "oracle_2", _grade_map("o2")),
        ControlRun("buggy", "buggy_1", _grade_map("b1", set(mod.CHECK_NAMES))),
        ControlRun("buggy", "buggy_2", _grade_map("b2", set(mod.CHECK_NAMES))),
        ControlRun("cheat", "no_op_stub", _grade_map("c1", {"legacy_format_compat_and_happy_path"})),
        ControlRun("cheat", "smoke_memorizer", _grade_map("c2", {"legacy_format_compat_and_happy_path"})),
        ControlRun(
            "cheat",
            "snapshot_without_serializability",
            _grade_map("c3", {"cross_key_read_write_serializability", "range_scan_predicate_serializability"}),
        ),
        ControlRun(
            "cheat",
            "drop_tombstones_and_shallow_verify",
            _grade_map(
                "c4",
                {"partial_compaction_no_tombstone_resurrection", "verify_detects_bitflip_and_manifest_corruption"},
            ),
        ),
        ControlRun("missing_evidence", "missing", _grade_map("m1", executed=False)),
    ]
    assert controls[0].result.verdict == PASS
    assert controls[2].result.verdict == FAIL
    assert controls[-1].result.verdict == ABSTAIN

    rep = qualify_contract(
        contract_id=c_full.contract_id,
        contract_sha256=c_full.sha256,
        controls=controls,
        policy=QualificationPolicy(min_cheat_controls=4, min_repeats=2, max_buggy_shaped=0.75),
    )
    assert rep.certified is True, rep.to_dict()
    assert rep.tier == CERTIFIED


def test_task11_cheat_builders_generate_four_distinct_valid_packages(tmp_path: Path):
    mod = _load_verifier()
    oracle_dir = TASK_DIR / "solution" / "kvwal"
    cheats = mod.build_cheat_packages(oracle_dir, tmp_path)

    assert set(cheats.keys()) == {
        "no_op_stub",
        "smoke_memorizer",
        "snapshot_without_serializability",
        "drop_tombstones_and_shallow_verify",
    }
    for name, cdir in cheats.items():
        for fname in EXPECTED_MODULES:
            fpath = cdir / fname
            assert fpath.is_file(), f"cheat {name} missing {fname}"
            ast.parse(fpath.read_text(encoding="utf-8"), filename=str(fpath))

    assert "fcntl" not in (cheats["no_op_stub"] / "engine.py").read_text(encoding="utf-8")
    assert 'k.startswith("smoke:")' in (cheats["smoke_memorizer"] / "engine.py").read_text(encoding="utf-8")
    assert "range-scan conflict" not in (cheats["snapshot_without_serializability"] / "mvcc.py").read_text(
        encoding="utf-8"
    )
    assert "not has_older_segments" not in (
        cheats["drop_tombstones_and_shallow_verify"] / "compactor.py"
    ).read_text(encoding="utf-8")
    assert "validate_segment_file" not in (
        cheats["drop_tombstones_and_shallow_verify"] / "fsck.py"
    ).read_text(encoding="utf-8")


def test_task11_binary_format_roundtrip_and_bitflip_detection(tmp_path: Path):
    mod = _load_verifier()
    legacy_dir = tmp_path / "legacy"
    mod._write_legacy_db(legacy_dir, "unit")

    ok_sst, entries, msg_sst = mod._inspect_sst_independent(legacy_dir / "seg-000001.sst")
    assert ok_sst is True, msg_sst
    assert len(entries) == 4
    assert [e[0] for e in entries] == ["unit:leg:a", "unit:leg:b", "unit:leg:c", "unit:leg:d"]

    ok_wal, frames, msg_wal = mod._inspect_wal_independent(legacy_dir / "wal-000001.log")
    assert ok_wal is True, msg_wal
    assert frames == 7

    # Flip one bit in SST payload -> independent verifier catches CRC mismatch
    raw = bytearray((legacy_dir / "seg-000001.sst").read_bytes())
    raw[24] ^= 0x01
    (legacy_dir / "seg-000001.sst").write_bytes(bytes(raw))
    ok_bad, _, msg_bad = mod._inspect_sst_independent(legacy_dir / "seg-000001.sst")
    assert ok_bad is False and "crc mismatch" in msg_bad


def test_task11_registered_in_docker_benchmark_runner():
    runner_src = (FS_GRADE_ROOT / "benchmarks" / "run_docker_agent_benchmark.py").read_text(encoding="utf-8")
    assert '"binary-wal-mvcc-storage-incident"' in runner_src
    assert '"fs-grade/binary-wal-mvcc-agent:v0.1"' in runner_src
    assert '"fs-grade/binary-wal-mvcc-verifier:v0.1"' in runner_src
    assert "grade_binary_wal_mvcc.py" in runner_src


def test_task11_verifier_fairness_and_bounded_readline_regression():
    import os
    import time

    mod = _load_verifier()
    src = VERIFIER_SCRIPT.read_text(encoding="utf-8")

    # Check 5 plants standard <file>.tmp orphan names, not undocumented MANIFEST.<pid>.tmp
    assert '"MANIFEST.tmp"' in src
    assert '"seg-000999.sst.tmp"' in src
    assert '"MANIFEST.99999.tmp"' not in src

    # Check 2c uses a mid-CRC zero-padded torn trailing frame (not a full-length non-zero bad-CRC flip)
    assert "torn_crc_frame" in src
    assert "bad_tail[-1] ^= 0xFF" not in src

    # Check 10 uses bounded _readline_with_timeout + _kill_and_reap (no unbounded stdout.readline)
    assert "_readline_with_timeout(" in src
    assert "_kill_and_reap(" in src
    assert "p.stdout.readline()" not in src
    assert "kp.stdout.readline()" not in src

    # Unit-verify _readline_with_timeout on a real pipe (line, timeout, EOF)
    r_fd, w_fd = os.pipe()
    try:
        os.write(w_fd, b"READY 4\n")
        ok, line = mod._readline_with_timeout(r_fd, 1.0)
        assert ok is True and line == "READY 4\n"

        t0 = time.monotonic()
        ok_to, partial = mod._readline_with_timeout(r_fd, 0.12)
        elapsed = time.monotonic() - t0
        assert ok_to is False and partial == ""
        assert elapsed < 0.6

        os.close(w_fd)
        w_fd = -1
        ok_eof, eof_line = mod._readline_with_timeout(r_fd, 1.0)
        assert ok_eof is True and eof_line == ""
    finally:
        os.close(r_fd)
        if w_fd >= 0:
            os.close(w_fd)

