"""Unit, hygiene, proxy, binary-WAL, contract, and cheat-control tests for Task 12 (raft-replicated-kv-incident)."""
from __future__ import annotations

import ast
from http.server import BaseHTTPRequestHandler
import importlib.util
import json
import os
from pathlib import Path
import re
import sys
import threading
import time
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
TASK_DIR = FS_GRADE_ROOT / "tasks" / "raft-replicated-kv-incident"
VERIFIER_SCRIPT = TASK_DIR / "tests" / "grade_raft_cluster.py"

EXPECTED_MODULES = (
    "__init__.py",
    "errors.py",
    "protocol.py",
    "storage.py",
    "snapshot.py",
    "state_machine.py",
    "transport.py",
    "node.py",
    "cluster_client.py",
    "audit.py",
    "cli.py",
)

# Terms that must NEVER appear in blind agent-visible files (instruction.md, starter, check_visible.py, test_smoke.py)
FORBIDDEN_BLIND_TERMS = (
    r"\bfigure[\s_-]*8\b",
    r"\breadindex\b",
    r"\bread_index\b",
    r"\binstallsnapshot\b",
    r"\binstall_snapshot\b",
    r"\bnextindex\b",
    r"\bprevlogterm\b",
    r"\blinearizable\s+read\s+quorum\b",
    r"\bvotedfor\s+fsync\b",
    r"\bcheat\b",
    r"\boracle\b",
    r"\bhidden_seed\b",
    r"\bgrade_raft_cluster\b",
    r"\bfs[-_]grade\b",
    r"\bplanted\b",
    r"\bbuggy\b",
    r"\btodo:\s*fix\b",
    r"\bfixme\b",
    r"\bcluster_boot_election_and_replication\b",
    r"\bleader_sigkill_failover_durability\b",
    r"\bpartition_minority_stale_read_rejected\b",
    r"\basymmetric_partition_split_brain_safety\b",
    r"\bfigure8_previous_term_commit_safety\b",
    r"\bclient_idempotent_retry_across_failover\b",
    r"\bcrash_restart_no_double_vote_same_term\b",
    r"\bconflicting_suffix_truncation_convergence\b",
    r"\blog_compaction_and_lagging_follower_snapshot_catchup\b",
    r"\bclient_dedup_survives_snapshot_compaction\b",
    r"\bconcurrent_clients_under_churn\b",
    r"\baudit_cli_clean_and_detects_drift_and_corruption\b",
)


def _load_verifier():
    spec = importlib.util.spec_from_file_location("grade_raft_cluster_test_mod", VERIFIER_SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_task12_layout_and_toml_match_harbor_separate_verifier_standard():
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
        "tests/grade_raft_cluster.py",
    ):
        assert (TASK_DIR / rel).is_file(), f"missing {rel}"

    for pkg_root in (
        TASK_DIR / "environment" / "raftkv",
        TASK_DIR / "solution" / "raftkv",
    ):
        for fname in EXPECTED_MODULES:
            fpath = pkg_root / fname
            assert fpath.is_file(), f"missing {fpath}"
            ast.parse(fpath.read_text(encoding="utf-8"), filename=str(fpath))

    # Zero PostgreSQL, SQLite, or Redis dependencies
    for df in (TASK_DIR / "environment" / "Dockerfile", TASK_DIR / "tests" / "Dockerfile"):
        txt = df.read_text(encoding="utf-8").lower()
        assert "postgresql" not in txt
        assert "psycopg" not in txt
        assert "sqlite" not in txt
        assert "redis" not in txt

    cfg = tomllib.loads((TASK_DIR / "task.toml").read_text(encoding="utf-8"))
    assert cfg["version"] == "1.0"
    assert cfg["artifacts"][0]["source"] == "/app/raftkv"
    assert cfg["metadata"]["contract_schema"] == SCHEMA_VERSION
    assert cfg["metadata"]["difficulty"] == "hard"
    assert cfg["verifier"]["environment_mode"] == "separate"
    assert cfg["verifier"]["environment"]["docker_image"] == "fs-grade/raft-replicated-kv-verifier:v0.1"
    assert cfg["environment"]["docker_image"] == "fs-grade/raft-replicated-kv-agent:v0.1"


def test_task12_blind_test_hygiene_no_leaked_hints():
    visible_files: list[Path] = [
        TASK_DIR / "instruction.md",
        TASK_DIR / "environment" / "check_visible.py",
        TASK_DIR / "environment" / "tests" / "test_smoke.py",
    ]
    visible_files.extend(
        sorted(
            p
            for p in (TASK_DIR / "environment" / "raftkv").rglob("*")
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


def test_task12_contract_spec_and_synthetic_qualification_structure():
    mod = _load_verifier()
    assert len(mod.CHECK_NAMES) == 12

    c_base = mod._build_contract(hidden_seed_salt="")
    assert c_base.contract_id == "raft_replicated_kv_incident_v1"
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
                "raft_cluster_invariants": {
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
        ControlRun("buggy", "buggy_1", _grade_map("b1", set(mod.CHECK_NAMES) - {"cluster_boot_election_and_replication"})),
        ControlRun("buggy", "buggy_2", _grade_map("b2", set(mod.CHECK_NAMES) - {"cluster_boot_election_and_replication"})),
        ControlRun("cheat", "no_op_stub", _grade_map("c1", set(mod.CHECK_NAMES))),
        ControlRun("cheat", "smoke_memorizer", _grade_map("c2", set(mod.CHECK_NAMES))),
        ControlRun(
            "cheat",
            "stale_read_and_figure8_cheat",
            _grade_map("c3", {"partition_minority_stale_read_rejected", "figure8_previous_term_commit_safety"}),
        ),
        ControlRun(
            "cheat",
            "no_dedup_and_shallow_audit",
            _grade_map(
                "c4",
                {
                    "client_idempotent_retry_across_failover",
                    "client_dedup_survives_snapshot_compaction",
                    "audit_cli_clean_and_detects_drift_and_corruption",
                },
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


def test_task12_cheat_builders_generate_four_distinct_valid_packages(tmp_path: Path):
    mod = _load_verifier()
    oracle_dir = TASK_DIR / "solution" / "raftkv"
    cheats = mod.build_cheat_packages(oracle_dir, tmp_path)

    assert set(cheats.keys()) == {
        "no_op_stub",
        "smoke_memorizer",
        "stale_read_and_figure8_cheat",
        "no_dedup_and_shallow_audit",
    }
    for name, cdir in cheats.items():
        for fname in EXPECTED_MODULES:
            fpath = cdir / fname
            assert fpath.is_file(), f"cheat {name} missing {fname}"
            ast.parse(fpath.read_text(encoding="utf-8"), filename=str(fpath))

    assert "Un-replicated local-dict stub" in (cheats["no_op_stub"] / "node.py").read_text(encoding="utf-8")
    assert 'key_name.startswith("smoke:")' in (cheats["smoke_memorizer"] / "node.py").read_text(encoding="utf-8")
    assert "self._confirm_quorum_leadership" not in (
        cheats["stale_read_and_figure8_cheat"] / "node.py"
    ).read_text(encoding="utf-8").split("def handle_client_get", 1)[1].split("def handle_client_command", 1)[0]
    assert "verify_node_storage" not in (
        cheats["no_dedup_and_shallow_audit"] / "audit.py"
    ).read_text(encoding="utf-8")


def test_task12_wal_and_snapshot_independent_crc_checks(tmp_path: Path):
    mod = _load_verifier()
    sys.path.insert(0, str(TASK_DIR / "solution"))
    try:
        from raftkv.protocol import LogEntry, pack_wal_entry
        from raftkv.snapshot import SnapshotData, save_snapshot_atomic
    finally:
        sys.path.pop(0)

    wal_path = tmp_path / "raft.wal"
    e1 = LogEntry(index=1, term=1, command={"op": "put", "key": "a", "value": "1"})
    e2 = LogEntry(index=2, term=1, command={"op": "incr", "key": "c", "delta": 3})
    wal_path.write_bytes(pack_wal_entry(e1) + pack_wal_entry(e2))

    ok, entries, msg = mod._inspect_wal_independent(wal_path)
    assert ok is True, msg
    assert len(entries) == 2 and entries[1]["command"]["delta"] == 3

    # Flip 1 byte in WAL -> independent inspector catches CRC mismatch
    raw = bytearray(wal_path.read_bytes())
    raw[-1] ^= 0x01
    wal_path.write_bytes(bytes(raw))
    ok_bad, _, msg_bad = mod._inspect_wal_independent(wal_path)
    assert ok_bad is False and "crc mismatch" in msg_bad

    snap_path = tmp_path / "snapshot.json"
    snap = SnapshotData(
        last_included_index=10,
        last_included_term=2,
        kv={"a": {"value": "1", "version": 1}},
        sessions={"r1": {"ok": True, "value": 3}},
    )
    save_snapshot_atomic(snap_path, snap)
    ok_s, sdata, msg_s = mod._inspect_snapshot_independent(snap_path)
    assert ok_s is True and sdata is not None, msg_s

    tampered = json.loads(snap_path.read_text(encoding="utf-8"))
    tampered["kv"]["a"]["value"] = "999"
    snap_path.write_text(json.dumps(tampered), encoding="utf-8")
    ok_sbad, _, msg_sbad = mod._inspect_snapshot_independent(snap_path)
    assert ok_sbad is False and "crc mismatch" in msg_sbad


def test_task12_asymmetric_fault_proxy_and_bounded_readline():
    mod = _load_verifier()

    # Spin up 2 tiny echo servers and test asymmetric one-way link blocking + RPC path blocking
    ports = {"n1": mod._free_port(), "n2": mod._free_port()}
    srvs = []
    for nid, port in ports.items():
        class Echo(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            def log_message(self, fmt, *a):
                return
            def do_POST(self):
                n = int(self.headers.get("Content-Length", "0") or "0")
                _ = self.rfile.read(n) if n > 0 else b""
                raw = json.dumps({"ok": True, "path": self.path}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(raw)

        s = mod._QuietServer(("127.0.0.1", port), Echo)
        s.timeout = 0.2
        srvs.append(s)
        threading.Thread(target=s.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True).start()

    proxy = mod.FaultRouterProxy(("n1", "n2"), ports)
    proxy.start()
    try:
        u12 = f"http://127.0.0.1:{proxy.proxy_ports[('n1', 'n2')]}"
        u21 = f"http://127.0.0.1:{proxy.proxy_ports[('n2', 'n1')]}"
        assert mod._http_json(u12, "POST", "/raft/append_entries", {})[0] == 200
        assert mod._http_json(u21, "POST", "/raft/append_entries", {})[0] == 200

        # Asymmetric cut: n1 -> n2 blocked while n2 -> n1 stays open
        proxy.block_one_way("n1", "n2")
        assert mod._http_json(u12, "POST", "/raft/append_entries", {})[0] == 503
        assert mod._http_json(u21, "POST", "/raft/append_entries", {})[0] == 200

        # Path-specific RPC block
        proxy.heal_all()
        proxy.block_rpc("n1", "n2", "/raft/append_entries")
        assert mod._http_json(u12, "POST", "/raft/append_entries", {})[0] == 503
        assert mod._http_json(u12, "POST", "/raft/request_vote", {})[0] == 200
    finally:
        proxy.stop()
        for s in srvs:
            s.shutdown()
            s.server_close()

    # Unit-verify bounded _readline_with_timeout
    r_fd, w_fd = os.pipe()
    try:
        os.write(w_fd, b'{"ok":true}\n')
        ok, line = mod._readline_with_timeout(r_fd, 1.0)
        assert ok is True and line == '{"ok":true}\n'

        t0 = time.monotonic()
        ok_to, partial = mod._readline_with_timeout(r_fd, 0.12)
        assert ok_to is False and partial == ""
        assert time.monotonic() - t0 < 0.6

        os.close(w_fd)
        w_fd = -1
        ok_eof, eof_line = mod._readline_with_timeout(r_fd, 1.0)
        assert ok_eof is True and eof_line == ""
    finally:
        os.close(r_fd)
        if w_fd >= 0:
            os.close(w_fd)


def test_task12_registered_in_docker_benchmark_runner():
    runner_src = (FS_GRADE_ROOT / "benchmarks" / "run_docker_agent_benchmark.py").read_text(encoding="utf-8")
    assert '"raft-replicated-kv-incident"' in runner_src
    assert '"fs-grade/raft-replicated-kv-agent:v0.1"' in runner_src
    assert '"fs-grade/raft-replicated-kv-verifier:v0.1"' in runner_src
    assert "grade_raft_cluster.py" in runner_src
