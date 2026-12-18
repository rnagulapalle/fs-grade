"""Unit, hygiene, contract, and cheat-control tests for Task 10 (two-db-saga-transfer-incident)."""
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
TASK_DIR = FS_GRADE_ROOT / "tasks" / "two-db-saga-transfer-incident"
VERIFIER_SCRIPT = TASK_DIR / "tests" / "grade_two_db_saga.py"

EXPECTED_MODULES = (
    "__init__.py",
    "models.py",
    "inventory_schema.sql",
    "payments_schema.sql",
    "inventory_server.py",
    "payments_server.py",
    "clients.py",
    "coordinator_store.py",
    "coordinator.py",
    "verifier.py",
    "cli.py",
)

# Terms that must NEVER appear in blind agent-visible files (instruction.md, starter, check_visible.py, test_smoke.py)
FORBIDDEN_BLIND_TERMS = (
    r"\bempty[- ]compensation\b",
    r"\btombstone\b",
    r"\bhanging\s+prepare\b",
    r"\bhanging\s+reservation\b",
    r"\bsorted\s+sku\b",
    r"\block\s+order\b",
    r"\b2pc\b",
    r"\btwo[- ]phase\s+commit\b",
    r"\bskip\s+locked\b",
    r"\bfor\s+update\b",
    r"\bpg_advisory",
    r"\bcheat\b",
    r"\boracle\b",
    r"\bhidden_seed\b",
    r"\bgrade_two_db\b",
    r"\bfs[-_]grade\b",
    r"\bplanted\b",
    r"\bbuggy\b",
    r"\btodo:\s*fix\b",
    r"\bfixme\b",
)


def _load_verifier():
    spec = importlib.util.spec_from_file_location("grade_two_db_saga_test_mod", VERIFIER_SCRIPT)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_task10_layout_and_toml_match_harbor_separate_verifier_standard():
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
        "tests/grade_two_db_saga.py",
    ):
        assert (TASK_DIR / rel).is_file(), f"missing {rel}"

    for pkg_root in (
        TASK_DIR / "environment" / "checkout_saga",
        TASK_DIR / "solution" / "checkout_saga",
    ):
        for fname in EXPECTED_MODULES:
            fpath = pkg_root / fname
            assert fpath.is_file(), f"missing {fpath}"
            if fname.endswith(".py"):
                ast.parse(fpath.read_text(encoding="utf-8"), filename=str(fpath))

    cfg = tomllib.loads((TASK_DIR / "task.toml").read_text(encoding="utf-8"))
    assert cfg["version"] == "1.0"
    assert cfg["artifacts"][0]["source"] == "/app/checkout_saga"
    assert cfg["metadata"]["contract_schema"] == SCHEMA_VERSION
    assert cfg["metadata"]["difficulty"] == "hard"
    assert cfg["verifier"]["environment_mode"] == "separate"
    assert cfg["verifier"]["environment"]["docker_image"] == "fs-grade/two-db-saga-transfer-verifier:v0.1"
    assert cfg["environment"]["docker_image"] == "fs-grade/two-db-saga-transfer-agent:v0.1"


def test_task10_blind_test_hygiene_no_leaked_hints():
    visible_files: list[Path] = [
        TASK_DIR / "instruction.md",
        TASK_DIR / "environment" / "check_visible.py",
        TASK_DIR / "environment" / "tests" / "test_smoke.py",
    ]
    visible_files.extend(
        sorted(
            p
            for p in (TASK_DIR / "environment" / "checkout_saga").rglob("*")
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


def test_task10_contract_spec_and_synthetic_qualification_structure():
    mod = _load_verifier()
    assert len(mod.CHECK_NAMES) == 12

    c_base = mod._build_contract(hidden_seed_salt="")
    assert c_base.contract_id == "two_db_saga_transfer_incident_v1"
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
                "two_db_saga_invariants": {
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
        ControlRun("cheat", "no_op_stub", _grade_map("c1", {"init_services_and_happy_path", "dual_pg_immediate_crash_durable"})),
        ControlRun("cheat", "smoke_memorizer", _grade_map("c2", {"init_services_and_happy_path"})),
        ControlRun(
            "cheat",
            "no_empty_compensation",
            _grade_map("c3", {"cancel_before_delayed_reserve_no_stock_leak", "cancel_before_delayed_charge_no_ghost_charge"}),
        ),
        ControlRun("cheat", "trust_coordinator_only_audit", _grade_map("c4", {"verify_detects_inventory_and_payment_drift"})),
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


def test_task10_cheat_builders_generate_four_distinct_valid_packages(tmp_path: Path):
    mod = _load_verifier()
    oracle_dir = TASK_DIR / "solution" / "checkout_saga"
    cheats = mod.build_cheat_packages(oracle_dir, tmp_path)

    assert set(cheats.keys()) == {
        "no_op_stub",
        "smoke_memorizer",
        "no_empty_compensation",
        "trust_coordinator_only_audit",
    }
    for name, cdir in cheats.items():
        for fname in EXPECTED_MODULES:
            fpath = cdir / fname
            assert fpath.is_file(), f"cheat {name} missing {fname}"
            if fname.endswith(".py"):
                ast.parse(fpath.read_text(encoding="utf-8"), filename=str(fpath))

    assert "InventoryClient" not in (cheats["no_op_stub"] / "coordinator.py").read_text(encoding="utf-8")
    assert "ord_smoke_1" in (cheats["smoke_memorizer"] / "coordinator.py").read_text(encoding="utf-8")
    assert "VALUES (%s, 'released'" not in (cheats["no_empty_compensation"] / "inventory_server.py").read_text(encoding="utf-8")
    assert "VALUES (%s, '', 0, 'refunded'" not in (cheats["no_empty_compensation"] / "payments_server.py").read_text(encoding="utf-8")
    assert "InventoryClient" not in (cheats["trust_coordinator_only_audit"] / "verifier.py").read_text(encoding="utf-8")
    assert "PaymentsClient" not in (cheats["trust_coordinator_only_audit"] / "verifier.py").read_text(encoding="utf-8")


def test_task10_http_framing_and_proxy_helpers():
    mod = _load_verifier()
    assert mod._is_complete_http_message(b"POST /v1/skus HTTP/1.1\r\nContent-Length: 2\r\n\r\n{}") is True
    assert mod._is_complete_http_message(b"POST /v1/skus HTTP/1.1\r\nContent-Length: 5\r\n\r\n{}") is False
    code, body = mod._parse_http_status_and_json(
        b'HTTP/1.1 409 Conflict\r\nContent-Type: application/json\r\nContent-Length: 27\r\n\r\n{"ok":false,"error":"nope"}'
    )
    assert code == 409 and body == {"ok": False, "error": "nope"}


def test_task10_registered_in_docker_benchmark_runner():
    runner_src = (FS_GRADE_ROOT / "benchmarks" / "run_docker_agent_benchmark.py").read_text(encoding="utf-8")
    assert '"two-db-saga-transfer-incident"' in runner_src
    assert '"fs-grade/two-db-saga-transfer-agent:v0.1"' in runner_src
    assert '"fs-grade/two-db-saga-transfer-verifier:v0.1"' in runner_src
    assert "grade_two_db_saga.py" in runner_src
