"""Tests for Harbor 0.26, OpenEnv 0.13, Prime verifiers v1, CheckpointBridge, and CLI."""
from __future__ import annotations

import json
from pathlib import Path

from fs_grade import (
    ABSTAIN,
    FAIL,
    PASS,
    SCHEMA_VERSION,
    ContractSpec,
    ObservationEnvelope,
    grade,
)
from fs_grade.adapters import (
    checkpoint_plan_to_contract,
    make_verifiers_rubric,
    rescore_trajectory,
    to_openenv_step,
    write_harbor_artifacts,
)
from fs_grade.cli import main as cli_main


def _simple_contract() -> ContractSpec:
    return ContractSpec.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "contract_id": "adapter_demo",
            "description": "Single check adapter test.",
            "expected_values": {"val": "ok"},
            "channels": {"state": {"kind": "http_snapshot", "read_only": True}},
            "stages": [{"id": "s1", "action": "run", "observe_channels": ["state"]}],
            "checks": [
                {
                    "id": "c1",
                    "stage": "s1",
                    "channel": "state",
                    "assertion": {"select": "status", "equals": "{val}", "count": 1},
                }
            ],
        }
    )


def _env(c: ContractSpec, status: str | None, available: bool = True) -> ObservationEnvelope:
    return ObservationEnvelope.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "run_id": "r1",
            "contract_sha256": c.sha256,
            "stage_results": {"s1": {"executed": True}},
            "observations": {
                "s1": {
                    "state": {
                        "available": available,
                        "payload": {"status": status} if available else None,
                    }
                }
            },
        }
    )


def test_harbor_adapter_writes_reward_json_on_decisive_and_omits_on_abstain(tmp_path: Path):
    c = _simple_contract()

    # PASS -> reward.json with strictly numeric values (Harbor 0.28 requirement), exit 0
    rc_pass = write_harbor_artifacts(
        grade(c, _env(c, "ok")),
        tmp_path,
        extra_metrics={"numeric_bonus": 1.0, "non_numeric_note": "proof_only"},
    )
    assert rc_pass == 0
    reward_json = json.loads((tmp_path / "reward.json").read_text(encoding="utf-8"))
    assert reward_json["reward"] == 1.0
    assert reward_json["numeric_bonus"] == 1.0
    assert "non_numeric_note" not in reward_json
    assert all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in reward_json.values())
    proof_pass = json.loads((tmp_path / "fs_grade_proof.json").read_text(encoding="utf-8"))
    assert proof_pass["verdict"] == PASS
    assert proof_pass["extra_metrics"]["non_numeric_note"] == "proof_only"

    # FAIL -> reward.json with 0.0, exit 0
    rc_fail = write_harbor_artifacts(grade(c, _env(c, "bad")), tmp_path)
    assert rc_fail == 0
    assert json.loads((tmp_path / "reward.json").read_text(encoding="utf-8"))["reward"] == 0.0

    # ABSTAIN -> removes stale reward.json, writes proof json, exits 2!
    rc_abstain = write_harbor_artifacts(grade(c, _env(c, None, available=False)), tmp_path)
    assert rc_abstain == 2
    assert not (tmp_path / "reward.json").exists()
    proof = json.loads((tmp_path / "fs_grade_proof.json").read_text(encoding="utf-8"))
    assert proof["verdict"] == ABSTAIN
    assert proof["terminal_reward"] is None


def test_openenv_and_verifiers_adapters_preserve_three_way_semantics():
    c = _simple_contract()
    rubric = make_verifiers_rubric(c)

    r_pass, m_pass = rubric(_env(c, "ok"))
    assert r_pass == 1.0 and m_pass["abstained"] == 0.0

    r_fail, m_fail = rubric(_env(c, "bad"))
    assert r_fail == 0.0 and m_fail["verdict"] == FAIL

    r_abs, m_abs = rubric(_env(c, None, available=False))
    assert r_abs is None and m_abs["abstained"] == 1.0

    oe_abs = to_openenv_step(rescore_trajectory(c, _env(c, None, available=False)))
    assert oe_abs["reward"] is None and oe_abs["info"]["abstain"] is True


def test_cli_grade_rescore_and_harbor_export(tmp_path: Path):
    c = _simple_contract()
    c_path = tmp_path / "contract.json"
    e_path = tmp_path / "envelope.json"
    out_path = tmp_path / "result.json"
    harbor_dir = tmp_path / "harbor_logs"

    c_path.write_text(json.dumps(c.to_dict()), encoding="utf-8")
    e_path.write_text(json.dumps(_env(c, "ok").to_dict()), encoding="utf-8")

    rc = cli_main(
        [
            "grade",
            "--contract",
            str(c_path),
            "--envelope",
            str(e_path),
            "--harbor-out",
            str(harbor_dir),
            "--json-out",
            str(out_path),
        ]
    )
    assert rc == 0
    assert json.loads((harbor_dir / "reward.json").read_text())["reward"] == 1.0

    rc2 = cli_main(["rescore", "--contract", str(c_path), "--envelope", str(e_path), "--json-out", str(out_path)])
    assert rc2 == 0
    assert json.loads(out_path.read_text())["verdict"] == PASS


def test_checkpoint_bridge_loads_real_interrupted_booking_contract():
    import pytest

    fixture = (
        Path(__file__).resolve().parents[3]
        / "backend/tests/fixtures/interrupted_booking_contract.json"
    )
    if not fixture.exists():
        pytest.skip("monorepo backend fixture not present in standalone public clone")
    plan_doc = json.loads(fixture.read_text(encoding="utf-8"))
    contract = checkpoint_plan_to_contract(
        plan_doc,
        progress_guard_stages={"name", "service", "partial", "disconnect"},
    )
    assert contract.contract_id == "interrupted_booking_v1"
    assert len(contract.stages) == len(plan_doc["steps"]) == 9
    assert len(contract.checks) == 9
    assert len(contract.sha256) == 64
