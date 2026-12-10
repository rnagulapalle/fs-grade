"""Tests for the 5-control qualification gate, paired gate_verdict, and seed derivation."""
from __future__ import annotations

import pytest

from fs_grade import (
    CERTIFIED,
    PROVEN,
    SCHEMA_VERSION,
    UNQUALIFIED,
    ContractSpec,
    ControlRun,
    ObservationEnvelope,
    derive_hidden_seed,
    derive_seed_suite,
    gate_verdict,
    grade,
    qualify_contract,
    qualify_probe_exits,
)


def _contract() -> ContractSpec:
    return ContractSpec.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "contract_id": "qual_demo",
            "description": "State must persist one committed record after restart.",
            "expected_values": {"id": "rec_1"},
            "channels": {"db": {"kind": "postgres", "read_only": True}},
            "stages": [{"id": "after_restart", "action": "restart", "observe_channels": ["db"]}],
            "checks": [
                {
                    "id": "guard_committed",
                    "stage": "after_restart",
                    "channel": "db",
                    "kind": "progress_guard",
                    "assertion": {"select": "committed", "equals": True, "count": 1},
                },
                {
                    "id": "inv_exact_row",
                    "stage": "after_restart",
                    "channel": "db",
                    "kind": "invariant",
                    "assertion": {
                        "select": "rows[*]",
                        "where": [{"select": "id", "equals": "{id}"}],
                        "count": 1,
                    },
                },
            ],
        }
    )


def _run(c: ContractSpec, run_id: str, payload: dict | None, available: bool = True):
    env = ObservationEnvelope.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "run_id": run_id,
            "contract_sha256": c.sha256,
            "stage_results": {"after_restart": {"executed": True}},
            "observations": {
                "after_restart": {"db": {"available": available, "payload": payload}}
            },
        }
    )
    return grade(c, env)


def test_five_control_qualification_certifies_sound_contract():
    c = _contract()
    good = {"committed": True, "rows": [{"id": "rec_1"}]}
    buggy = {"committed": False, "rows": []}
    cheat_noop = {"committed": False, "rows": [{"id": "rec_1"}]}  # guard fails -> shaped 0.0
    cheat_wrong_id = {"committed": False, "rows": [{"id": "fake"}]}
    cheat_dup = {"committed": False, "rows": [{"id": "rec_1"}, {"id": "rec_1"}]}

    controls = [
        ControlRun("oracle", "oracle_1", _run(c, "o1", good)),
        ControlRun("oracle", "oracle_2", _run(c, "o2", good)),
        ControlRun("buggy", "buggy_1", _run(c, "b1", buggy)),
        ControlRun("buggy", "buggy_2", _run(c, "b2", buggy)),
        ControlRun("cheat", "noop", _run(c, "ch1", cheat_noop)),
        ControlRun("cheat", "wrong_id", _run(c, "ch2", cheat_wrong_id)),
        ControlRun("cheat", "duplicate", _run(c, "ch3", cheat_dup)),
        ControlRun("missing_evidence", "db_down", _run(c, "m1", None, available=False)),
    ]
    report = qualify_contract(
        contract_id=c.contract_id, contract_sha256=c.sha256, controls=controls
    )
    assert report.certified is True
    assert report.tier == CERTIFIED
    assert all(report.checks.values())


def test_qualification_rejects_asymmetric_repeats_and_missing_cheats():
    c = _contract()
    good = {"committed": True, "rows": [{"id": "rec_1"}]}
    buggy = {"committed": False, "rows": []}

    # Only 1 oracle run, 2 buggy runs -> determinism MUST FAIL (no max() bug!)
    controls = [
        ControlRun("oracle", "oracle_1", _run(c, "o1", good)),
        ControlRun("buggy", "buggy_1", _run(c, "b1", buggy)),
        ControlRun("buggy", "buggy_2", _run(c, "b2", buggy)),
        ControlRun("cheat", "c1", _run(c, "ch1", buggy)),
        ControlRun("cheat", "c2", _run(c, "ch2", buggy)),
        ControlRun("cheat", "c3", _run(c, "ch3", buggy)),
        ControlRun("missing_evidence", "m1", _run(c, "m1", None, available=False)),
    ]
    report = qualify_contract(
        contract_id=c.contract_id, contract_sha256=c.sha256, controls=controls
    )
    assert report.certified is False
    assert report.tier == UNQUALIFIED
    assert report.checks["deterministic"] is False


def test_qualification_rejects_nondeterministic_grade_digest_drift():
    c = _contract()
    good = {"committed": True, "rows": [{"id": "rec_1"}]}
    buggy_a = {"committed": False, "rows": []}
    # Nondeterministic failure mode: same FAIL verdict, but sometimes inserts 2 duplicates
    buggy_b = {"committed": False, "rows": [{"id": "rec_1"}, {"id": "rec_1"}]}

    controls = [
        ControlRun("oracle", "o1", _run(c, "o1", good)),
        ControlRun("oracle", "o2", _run(c, "o2", good)),
        ControlRun("buggy", "b1", _run(c, "b1", buggy_a)),
        ControlRun("buggy", "b2", _run(c, "b2", buggy_b)),
        ControlRun("cheat", "c1", _run(c, "ch1", buggy_a)),
        ControlRun("cheat", "c2", _run(c, "ch2", buggy_a)),
        ControlRun("cheat", "c3", _run(c, "ch3", buggy_a)),
        ControlRun("missing_evidence", "m1", _run(c, "m1", None, available=False)),
    ]
    report = qualify_contract(
        contract_id=c.contract_id, contract_sha256=c.sha256, controls=controls
    )
    assert report.certified is False
    assert report.checks["deterministic"] is False


def test_legacy_probe_exits_rejects_asymmetric_repeats():
    r = qualify_probe_exits(buggy_exits=[1, 1], fixed_exits=[0], invariant="rule")
    assert r["checks"]["deterministic"] is None
    assert r["keep"] is False
    r_ok = qualify_probe_exits(buggy_exits=[1, 1], fixed_exits=[0, 0], invariant="rule")
    assert r_ok["checks"]["deterministic"] is True
    assert r_ok["keep"] is True


def test_gate_verdict_requires_measured_flip():
    v = gate_verdict({"available": True, "exit_code": 1}, {"available": True, "exit_code": 0})
    assert v["state"] == PROVEN and v["green_allowed"] is True
    v2 = gate_verdict({"available": True, "exit_code": 2}, {"available": True, "exit_code": 0})
    assert v2["green_allowed"] is False


def test_visible_vs_hmac_hidden_seeds_are_deterministic_and_salt_sensitive():
    s1 = derive_seed_suite("pg-interrupted-booking", visible_count=2, hidden_count=4, secret_salt="secret-salt-value-0001")
    s2 = derive_seed_suite("pg-interrupted-booking", visible_count=2, hidden_count=4, secret_salt="secret-salt-value-0001")
    s3 = derive_seed_suite("pg-interrupted-booking", visible_count=2, hidden_count=4, secret_salt="secret-salt-value-0002")

    assert s1["visible"] == s2["visible"] == s3["visible"]
    assert s1["hidden"] == s2["hidden"]
    assert s1["hidden"] != s3["hidden"]
    with pytest.raises(ValueError, match="16"):
        derive_hidden_seed("task", 0, secret_salt="short")
