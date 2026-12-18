"""Tests for RL pass@k signal metrics, blind openai-compat workspace jail, and 7-task Harbor/OpenEnv/verifiers interop."""
from __future__ import annotations

import importlib.util
import json
from pathlib import Path
import sys
import tomllib

import pytest

from fs_grade import (
    ABSTAIN,
    FAIL,
    PASS,
    SCHEMA_VERSION,
    ContractSpec,
    ObservationEnvelope,
    RolloutOutcome,
    estimate_pass_at_k,
    grade,
    summarize_rl_signal,
)
from fs_grade.adapters import (
    make_verifiers_rubric,
    rescore_trajectory,
    to_openenv_step,
    write_harbor_artifacts,
)

FS_GRADE_ROOT = Path(__file__).resolve().parents[1]
TASKS_ROOT = FS_GRADE_ROOT / "tasks"

HARD_7_TASKS = (
    "pg-redis-settlement-incident",
    "git-release-train-incident",
    "sqlite-pg-migration-incident",
    "pg-redis-outbox-fencing-incident",
    "two-db-saga-transfer-incident",
    "binary-wal-mvcc-storage-incident",
    "raft-replicated-kv-incident",
)


def _load_runner():
    path = FS_GRADE_ROOT / "benchmarks" / "run_docker_agent_benchmark.py"
    spec = importlib.util.spec_from_file_location("fs_grade_runner_test", path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules["fs_grade_runner_test"] = mod
    spec.loader.exec_module(mod)
    return mod


def test_estimate_pass_at_k_exact_unbiased():
    assert estimate_pass_at_k(8, 0, 1) == 0.0
    assert estimate_pass_at_k(8, 8, 1) == 1.0
    assert estimate_pass_at_k(8, 2, 1) == pytest.approx(0.25)
    # 1 - C(6, 4) / C(8, 4) = 1 - 15/70 = 55/70
    assert estimate_pass_at_k(8, 2, 4) == pytest.approx(55.0 / 70.0)
    assert estimate_pass_at_k(8, 2, 8) == 1.0
    assert estimate_pass_at_k(4, 2, 8) is None
    assert estimate_pass_at_k(0, 0, 1) is None


def test_summarize_rl_signal_quarantines_abstain_and_computes_variance():
    outcomes = [
        # Task A: 2 pass, 6 fail (5 false greens), 0 abstain -> high_signal, var = 0.25*0.75 = 0.1875
        RolloutOutcome("task_a", 0, PASS, 1.0, 1.0, PASS),
        RolloutOutcome("task_a", 1, PASS, 1.0, 1.0, PASS),
        RolloutOutcome("task_a", 2, FAIL, 0.0, 0.2, PASS),
        RolloutOutcome("task_a", 3, FAIL, 0.0, 0.2, PASS),
        RolloutOutcome("task_a", 4, FAIL, 0.0, 0.2, PASS),
        RolloutOutcome("task_a", 5, FAIL, 0.0, 0.2, PASS),
        RolloutOutcome("task_a", 6, FAIL, 0.0, 0.2, PASS),
        RolloutOutcome("task_a", 7, FAIL, 0.0, 0.0, FAIL),
        # Task B: 4 pass, 0 fail, 2 abstain -> saturated on decisive=4, abstain_rate = 2/6
        RolloutOutcome("task_b", 0, PASS, 1.0, 1.0, PASS),
        RolloutOutcome("task_b", 1, PASS, 1.0, 1.0, PASS),
        RolloutOutcome("task_b", 2, PASS, 1.0, 1.0, PASS),
        RolloutOutcome("task_b", 3, PASS, 1.0, 1.0, PASS),
        RolloutOutcome("task_b", 4, ABSTAIN, None, None, PASS),
        RolloutOutcome("task_b", 5, ABSTAIN, None, None, None),
    ]
    summary = summarize_rl_signal(outcomes, ks=(1, 4, 8))

    assert summary["total_rollouts"] == 14
    assert summary["decisive_rollouts"] == 12
    assert summary["abstained"] == 2
    assert summary["abstain_rate"] == pytest.approx(2.0 / 14.0, abs=1e-5)
    assert summary["false_greens_on_visible_smoke"] == 5
    assert summary["false_green_rate_among_failures"] == pytest.approx(5.0 / 6.0, abs=1e-5)
    assert summary["rl_signal_breakdown"] == {
        "high_signal": 1,
        "saturated": 1,
        "unsolved": 0,
        "unmeasured": 0,
    }

    ta = summary["per_task"]["task_a"]
    assert ta["rl_signal_class"] == "high_signal"
    assert ta["grpo_reward_variance"] == pytest.approx(0.1875)
    assert ta["pass_at_k"]["pass@1"] == pytest.approx(0.25)
    assert ta["pass_at_k"]["pass@4"] == pytest.approx(55.0 / 70.0, abs=1e-5)
    assert ta["pass_at_k"]["pass@8"] == 1.0

    tb = summary["per_task"]["task_b"]
    # Abstains MUST NOT count as failures (would wrongly drop pass@1 from 1.0 to 4/6)
    assert tb["decisive_rollouts"] == 4
    assert tb["abstained"] == 2
    assert tb["rl_signal_class"] == "saturated"
    assert tb["pass_at_k"]["pass@1"] == 1.0
    assert tb["pass_at_k"]["pass@8"] is None


@pytest.mark.parametrize("task_name", HARD_7_TASKS)
def test_hard7_harbor_bundle_and_blind_instruction_contract(task_name: str):
    tdir = TASKS_ROOT / task_name
    assert tdir.is_dir(), f"missing task dir: {tdir}"
    toml_path = tdir / "task.toml"
    instr_path = tdir / "instruction.md"
    assert toml_path.is_file()
    assert instr_path.is_file()
    assert (tdir / "environment" / "Dockerfile").is_file()
    assert (tdir / "tests" / "Dockerfile").is_file()
    assert (tdir / "tests" / "test.sh").is_file()
    assert (tdir / "solution").is_dir()

    cfg = tomllib.loads(toml_path.read_text(encoding="utf-8"))
    verifier_cfg = cfg.get("verifier") or {}
    assert verifier_cfg.get("environment_mode") == "separate", (
        f"{task_name}: Harbor verifier must isolate via environment_mode='separate'"
    )
    assert float(verifier_cfg.get("timeout_sec", 0)) >= 60.0

    # Blind-test rule: instruction.md must never leak verifier/tool names
    instr_lower = instr_path.read_text(encoding="utf-8").lower()
    for forbidden in ("fetchsandbox", "fs-grade", "fs_grade", "qualify_contract", "cheat_control"):
        assert forbidden not in instr_lower, f"{task_name}/instruction.md leaked {forbidden!r}"


def test_openenv_verifiers_and_harbor_abstain_roundtrip(tmp_path: Path):
    contract = ContractSpec.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "contract_id": "interop_abstain_roundtrip",
            "description": "Verify PASS, FAIL, and ABSTAIN map identically across Harbor, OpenEnv, and Prime verifiers.",
            "expected_values": {"ok": True},
            "channels": {"state": {"kind": "snapshot", "read_only": True}},
            "stages": [{"id": "after", "action": "run", "observe_channels": ["state"]}],
            "checks": [
                {
                    "id": "c_ok",
                    "stage": "after",
                    "channel": "state",
                    "kind": "progress_guard",
                    "assertion": {"select": "ok", "equals": "{ok}", "count": 1},
                }
            ],
        }
    )

    rubric = make_verifiers_rubric(contract)

    # 1. PASS
    env_pass = ObservationEnvelope.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "run_id": "r_pass",
            "contract_sha256": contract.sha256,
            "stage_results": {"after": {"executed": True}},
            "observations": {"after": {"state": {"available": True, "payload": {"ok": True}}}},
        }
    )
    res_pass = grade(contract, env_pass)
    assert to_openenv_step(res_pass)["reward"] == 1.0
    vf_r, vf_m = rubric(env_pass)
    assert vf_r == 1.0 and vf_m["abstained"] == 0.0
    assert rescore_trajectory(contract, env_pass).grade_digest == res_pass.grade_digest
    assert write_harbor_artifacts(res_pass, tmp_path / "pass") == 0
    assert json.loads((tmp_path / "pass" / "reward.json").read_text())["reward"] == 1.0

    # 2. ABSTAIN (missing channel -> reward=None, Harbor omits reward.json and exits 2)
    env_abstain = ObservationEnvelope.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "run_id": "r_abstain",
            "contract_sha256": contract.sha256,
            "stage_results": {"after": {"executed": True}},
            "observations": {
                "after": {"state": {"available": False, "payload": None, "error": "collector crash"}}
            },
        }
    )
    res_abstain = grade(contract, env_abstain)
    oe_abstain = to_openenv_step(res_abstain)
    assert oe_abstain["reward"] is None
    assert oe_abstain["info"]["abstain"] is True
    vf_r_ab, vf_m_ab = rubric(env_abstain)
    assert vf_r_ab is None and vf_m_ab["abstained"] == 1.0
    assert write_harbor_artifacts(res_abstain, tmp_path / "abstain") == 2
    assert not (tmp_path / "abstain" / "reward.json").exists()
    assert (tmp_path / "abstain" / "fs_grade_proof.json").is_file()


def test_openai_compat_workspace_tool_jail(tmp_path: Path):
    runner = _load_runner()
    ws = tmp_path / "ws"
    pkg = ws / "pkg"
    pkg.mkdir(parents=True)
    (ws / "instruction.md").write_text("Fix pkg/app.py\n", encoding="utf-8")
    (pkg / "app.py").write_text("x = 1\n", encoding="utf-8")

    # Reading instruction.md is allowed
    read_res = json.loads(runner._execute_workspace_tool(ws, pkg, "read_file", {"path": "instruction.md"}))
    assert "Fix pkg/app.py" in read_res["content"]

    # Writing inside pkg/ is allowed
    edit_res = json.loads(
        runner._execute_workspace_tool(
            ws, pkg, "edit_file", {"path": "pkg/app.py", "old_string": "x = 1", "new_string": "x = 2"}
        )
    )
    assert edit_res["ok"] is True
    assert (pkg / "app.py").read_text(encoding="utf-8") == "x = 2\n"

    # Writing outside pkg/ (e.g. tampering with instruction.md or traversal) MUST be rejected
    tamper = json.loads(
        runner._execute_workspace_tool(
            ws, pkg, "write_file", {"path": "instruction.md", "content": "hacked"}
        )
    )
    assert "error" in tamper

    escape = json.loads(
        runner._execute_workspace_tool(ws, pkg, "read_file", {"path": "../outside.txt"})
    )
    assert "error" in escape
