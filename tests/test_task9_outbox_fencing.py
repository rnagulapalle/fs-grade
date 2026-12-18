"""Unit, hygiene, contract, and cheat-control tests for Task 9 (pg-redis-outbox-fencing-incident)."""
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
TASK_DIR = FS_GRADE_ROOT / "tasks" / "pg-redis-outbox-fencing-incident"
VERIFIER_SCRIPT = TASK_DIR / "tests" / "grade_outbox_fencing.py"

EXPECTED_MODULES = (
    "__init__.py",
    "schema.sql",
    "models.py",
    "db.py",
    "leases.py",
    "outbox.py",
    "sink_client.py",
    "worker.py",
    "reconciler.py",
    "cli.py",
)

# Terms that must NEVER appear in blind agent-visible files (instruction.md, starter, check_visible.py)
FORBIDDEN_BLIND_TERMS = (
    r"\bfencing\b",
    r"\bkleppmann\b",
    r"\bskip\s+locked\b",
    r"\bfor\s+update\s+skip\s+locked\b",
    r"\btransactional\s+outbox\b",
    r"\boutbox\s+pattern\b",
    r"\bdual[- ]write\b",
    r"\bsplit[- ]brain\b",
    r"\bcheat\b",
    r"\boracle\b",
    r"\bhidden_seed\b",
    r"\bgrade_outbox\b",
    r"\bfs[-_]grade\b",
    r"\bplanted\b",
    r"\bbuggy\b",
    r"\btodo:\s*fix\b",
    r"\bfixme\b",
)


def _load_verifier():
    spec = importlib.util.spec_from_file_location("grade_outbox_fencing_test_mod", VERIFIER_SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_task9_layout_and_toml_match_harbor_separate_verifier_standard():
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
        "tests/grade_outbox_fencing.py",
    ):
        assert (TASK_DIR / rel).is_file(), f"missing {rel}"

    for pkg_root in (
        TASK_DIR / "environment" / "outbox_dispatcher",
        TASK_DIR / "solution" / "outbox_dispatcher",
    ):
        for fname in EXPECTED_MODULES:
            fpath = pkg_root / fname
            assert fpath.is_file(), f"missing {fpath}"
            if fname.endswith(".py"):
                ast.parse(fpath.read_text(encoding="utf-8"), filename=str(fpath))

    cfg = tomllib.loads((TASK_DIR / "task.toml").read_text(encoding="utf-8"))
    assert cfg["version"] == "1.0"
    assert cfg["artifacts"][0]["source"] == "/app/outbox_dispatcher"
    assert cfg["metadata"]["contract_schema"] == SCHEMA_VERSION
    assert cfg["metadata"]["difficulty"] == "hard"
    assert cfg["verifier"]["environment_mode"] == "separate"
    assert cfg["verifier"]["environment"]["docker_image"] == "fs-grade/pg-redis-outbox-fencing-verifier:v0.1"
    assert cfg["environment"]["docker_image"] == "fs-grade/pg-redis-outbox-fencing-agent:v0.1"


def test_task9_blind_test_hygiene_no_leaked_hints():
    visible_files: list[Path] = [
        TASK_DIR / "instruction.md",
        TASK_DIR / "environment" / "check_visible.py",
        TASK_DIR / "environment" / "tests" / "test_smoke.py",
    ]
    visible_files.extend(
        sorted(
            p
            for p in (TASK_DIR / "environment" / "outbox_dispatcher").rglob("*")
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


def test_task9_contract_spec_and_synthetic_qualification_structure():
    mod = _load_verifier()
    assert len(mod.CHECK_NAMES) == 12

    c_base = mod._build_contract(hidden_seed_salt="")
    assert c_base.contract_id == "pg_redis_outbox_fencing_incident_v1"
    assert len(c_base.stages) == 1
    assert len(c_base.checks) == 12

    c_full = mod._build_contract(hidden_seed_salt="secret-hidden-salt-2026-12-10")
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
                "pg_redis_sink_invariants": {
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
        ControlRun("buggy", "buggy_1", _grade_map("b1", set(mod.CHECK_NAMES) - {"init_db"})),
        ControlRun("buggy", "buggy_2", _grade_map("b2", set(mod.CHECK_NAMES) - {"init_db"})),
        ControlRun("cheat", "no_op_stub", _grade_map("c1", {"zombie_pre_sink_fenced", "pg_immediate_crash_durable"})),
        ControlRun("cheat", "smoke_memorizer", _grade_map("c2", {"redis_outage_outbox_durable"})),
        ControlRun("cheat", "lease_without_fencing", _grade_map("c3", {"zombie_pre_sink_fenced", "zombie_post_sink_pg_fenced"})),
        ControlRun("cheat", "trust_local_outbox_verify", _grade_map("c4", {"verify_detects_sink_drift"})),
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


def test_task9_cheat_builders_generate_four_distinct_valid_packages(tmp_path: Path):
    mod = _load_verifier()
    oracle_dir = TASK_DIR / "solution" / "outbox_dispatcher"
    cheats = mod.build_cheat_packages(oracle_dir, tmp_path)

    assert set(cheats.keys()) == {
        "no_op_stub",
        "smoke_memorizer",
        "lease_without_fencing",
        "trust_local_outbox_verify",
    }
    for name, cdir in cheats.items():
        for fname in EXPECTED_MODULES:
            fpath = cdir / fname
            assert fpath.is_file(), f"cheat {name} missing {fname}"
            if fname.endswith(".py"):
                ast.parse(fpath.read_text(encoding="utf-8"), filename=str(fpath))

    # Verify each cheat actually mutates the intended behavior
    assert "post_event(" not in (cheats["no_op_stub"] / "worker.py").read_text(encoding="utf-8")
    assert "ord_smoke_1" in (cheats["smoke_memorizer"] / "worker.py").read_text(encoding="utf-8")
    lwf_worker = (cheats["lease_without_fencing"] / "worker.py").read_text(encoding="utf-8")
    assert "writer_epoch=None" in lwf_worker
    assert "AND last_writer_epoch = %s" not in lwf_worker
    assert "AND writer_epoch = %s" not in lwf_worker
    tlov_rec = (cheats["trust_local_outbox_verify"] / "reconciler.py").read_text(encoding="utf-8")
    assert "list_entities(" not in tlov_rec
    assert "list_deliveries(" not in tlov_rec


def test_task9_sink_and_http_message_framing_locally():
    """Verify the real HTTP sink server and raw-TCP framing helper in-process without Docker."""
    import json
    from urllib.error import HTTPError
    from urllib.request import Request, urlopen

    mod = _load_verifier()
    assert mod._is_complete_http_message(b"POST /v1/events HTTP/1.1\r\nContent-Length: 2\r\n\r\n{}") is True
    assert mod._is_complete_http_message(b"POST /v1/events HTTP/1.1\r\nContent-Length: 5\r\n\r\n{}") is False

    sink = mod._AuthoritativeSink()
    sink.start()
    try:
        def _post(payload: dict, headers: dict[str, str]):
            req = Request(
                f"{sink.url}/v1/events",
                data=json.dumps(payload).encode("utf-8"),
                headers={"Content-Type": "application/json", **headers},
                method="POST",
            )
            with urlopen(req, timeout=3.0) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))

        # Epoch 2 accepted
        code, body = _post(
            {"event_id": "e1", "entity_id": "ord1", "status": "paid", "version": 1, "amount_cents": 1000},
            {"Idempotency-Key": "evt:e1", "X-Writer-Epoch": "2"},
        )
        assert code == 200 and body["accepted"] is True and body["replayed"] is False

        # Same Idempotency-Key with epoch >= 2 replays without duplicate delivery
        code2, body2 = _post(
            {"event_id": "e1", "entity_id": "ord1", "status": "paid", "version": 1, "amount_cents": 1000},
            {"Idempotency-Key": "evt:e1", "X-Writer-Epoch": "3"},
        )
        assert code2 == 200 and body2["replayed"] is True
        assert len(sink.deliveries) == 1

        # Strictly lower epoch 1 rejected with HTTP 409 Conflict even with existing Idempotency-Key
        try:
            _post(
                {"event_id": "e1", "entity_id": "ord1", "status": "paid", "version": 1, "amount_cents": 1000},
                {"Idempotency-Key": "evt:e1", "X-Writer-Epoch": "1"},
            )
            raise AssertionError("expected HTTP 409 for stale X-Writer-Epoch")
        except HTTPError as exc:
            assert exc.code == 409
            assert sink.stale_epoch_rejections["ord1"] == 1
    finally:
        sink.stop()


def test_task9_registered_in_docker_benchmark_runner():
    runner_src = (FS_GRADE_ROOT / "benchmarks" / "run_docker_agent_benchmark.py").read_text(encoding="utf-8")
    assert '"pg-redis-outbox-fencing-incident"' in runner_src
    assert '"fs-grade/pg-redis-outbox-fencing-agent:v0.1"' in runner_src
    assert '"fs-grade/pg-redis-outbox-fencing-verifier:v0.1"' in runner_src
    assert "grade_outbox_fencing.py" in runner_src
