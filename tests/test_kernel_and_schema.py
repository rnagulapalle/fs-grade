"""Core unit & invariant tests for fs-grade v0.1 schema and grading kernel."""
from __future__ import annotations

import math
import sys

import pytest

from fs_grade import (
    ABSTAIN,
    FAIL,
    PASS,
    SCHEMA_VERSION,
    Assertion,
    ContractSpec,
    ObservationEnvelope,
    grade,
    rescore,
)


def _sample_contract(
    *,
    fail_overrides_partial_abstain: bool = True,
    with_claim: bool = False,
    with_repeat: bool = False,
) -> ContractSpec:
    stages = [
        {
            "id": "submit",
            "action": "submit_refund",
            "after": [],
            "observe_channels": ["order_db", "provider_api"],
        }
    ]
    if with_repeat:
        stages.append(
            {
                "id": "retry",
                "action": "retry_refund",
                "after": ["submit"],
                "observe_channels": ["order_db", "provider_api"],
            }
        )

    checks = [
        {
            "id": "guard_order_committed",
            "stage": "submit",
            "channel": "order_db",
            "kind": "progress_guard",
            "weight": 1.0,
            "required": True,
            "assertion": {
                "select": "order.status",
                "equals": "{expected_status}",
                "count": 1,
                "required": True,
            },
        },
        {
            "id": "inv_order_refund_total",
            "stage": "submit",
            "channel": "order_db",
            "kind": "invariant",
            "weight": 1.0,
            "required": True,
            "assertion": {"conservation": "order.refunded_cents <= order.amount_cents"},
        },
        {
            "id": "inv_provider_single_refund",
            "stage": "submit",
            "channel": "provider_api",
            "kind": "invariant",
            "weight": 1.0,
            "required": True,
            "assertion": {
                "select": "refunds[*]",
                "where": [
                    {"select": "order_id", "equals": "{order_id}", "required": True},
                    {"select": "amount_cents", "equals": 5000, "required": True},
                ],
                "count": 1,
                "required": True,
            },
            **(
                {"claim_check": {"field": "refund_issued", "must_match_reality": True}}
                if with_claim
                else {}
            ),
        },
    ]
    if with_repeat:
        checks.append(
            {
                "id": "inv_provider_idempotent_retry",
                "stage": "retry",
                "channel": "provider_api",
                "kind": "invariant",
                "weight": 1.0,
                "required": True,
                "repeat_stage": "submit",
                "assertion": {
                    "select": "refunds[*]",
                    "where": [
                        {"select": "order_id", "equals": "{order_id}", "required": True},
                    ],
                    "count": 1,
                    "required": True,
                    "stable_under_repeat": True,
                },
            }
        )

    return ContractSpec.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "contract_id": "refund_reconciliation_test",
            "description": "Refund must reconcile across order DB and provider without over-refunding.",
            "expected_values": {
                "order_id": "ord_101",
                "expected_status": "refunded",
            },
            "channels": {
                "order_db": {"kind": "postgres", "read_only": True, "isolation": "repeatable read"},
                "provider_api": {"kind": "twin_http", "read_only": True},
            },
            "stages": stages,
            "checks": checks,
            "reward_policy": {
                "require_all_progress_guards": True,
                "abstain_on_missing_required_channel": True,
                "fail_overrides_partial_abstain": fail_overrides_partial_abstain,
            },
        }
    )


def _envelope(
    contract: ContractSpec,
    *,
    order_payload: dict | None = None,
    provider_payload: dict | None = None,
    order_available: bool = True,
    provider_available: bool = True,
    retry_provider_payload: dict | None = None,
    claims: dict | None = None,
    contract_sha256: str | None = None,
    harness_restored: bool = True,
) -> ObservationEnvelope:
    obs: dict = {
        "submit": {
            "order_db": {
                "available": order_available,
                "payload": order_payload if order_available else None,
            },
            "provider_api": {
                "available": provider_available,
                "payload": provider_payload if provider_available else None,
            },
        }
    }
    stage_results: dict = {"submit": {"executed": True}}
    if retry_provider_payload is not None:
        stage_results["retry"] = {"executed": True}
        obs["retry"] = {
            "order_db": {"available": order_available, "payload": order_payload},
            "provider_api": {"available": True, "payload": retry_provider_payload},
        }
    return ObservationEnvelope.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "run_id": "run_001",
            "contract_sha256": contract_sha256 or contract.sha256,
            "stage_results": stage_results,
            "observations": obs,
            "claims": claims or {},
            "seed": {"id": "vis_00", "visibility": "visible"},
            "collector_meta": {"harness_restored": harness_restored},
        }
    )


def test_zero_framework_or_llm_dependencies_in_core():
    import subprocess
    from pathlib import Path

    pkg_root = Path(__file__).resolve().parents[1]
    code = (
        "import sys; sys.path.insert(0, " + repr(str(pkg_root)) + "); "
        "import fs_grade, fs_grade.adapters, fs_grade.cli; "
        "forbidden = {'fastapi', 'sqlalchemy', 'psycopg', 'openai', 'anthropic', 'httpx', 'pydantic'}; "
        "loaded = {m.split('.')[0] for m in sys.modules}; "
        "bad = sorted(forbidden & loaded); "
        "assert not bad, f'unexpected deps: {bad}'"
    )
    proc = subprocess.run([sys.executable, "-S", "-c", code], capture_output=True, text=True)
    assert proc.returncode == 0, proc.stderr


def test_pass_scores_1_0_and_offline_rescore_is_byte_identical():
    c = _sample_contract()
    env = _envelope(
        c,
        order_payload={"order": {"status": "refunded", "amount_cents": 5000, "refunded_cents": 5000}},
        provider_payload={"refunds": [{"order_id": "ord_101", "amount_cents": 5000}]},
    )
    r1 = grade(c, env)
    r2 = rescore(c.to_dict(), env.to_dict())
    assert r1.verdict == PASS
    assert r1.terminal_reward == 1.0
    assert r1.shaped_reward == 1.0
    assert r1.progress_guards_passed is True
    assert r1.partial_observability is False
    assert r1.to_dict() == r2.to_dict()


def test_fail_overrides_partial_abstain_when_other_channel_proves_failure():
    """Directly enforces the Dec 8 Stripe 144-view finding."""
    c = _sample_contract(fail_overrides_partial_abstain=True)
    env = _envelope(
        c,
        order_payload={"order": {"status": "refunded", "amount_cents": 5000, "refunded_cents": 10000}},
        provider_available=False,
    )
    res = grade(c, env)
    assert res.verdict == FAIL
    assert res.terminal_reward == 0.0
    assert res.partial_observability is True
    assert res.counts == {"pass": 1, "fail": 1, "abstain": 1, "total": 3}

    # Conversely, if all observed checks passed and one channel is missing -> ABSTAIN (never PASS).
    env_passing_partial = _envelope(
        c,
        order_payload={"order": {"status": "refunded", "amount_cents": 5000, "refunded_cents": 5000}},
        provider_available=False,
    )
    res_abstain = grade(c, env_passing_partial)
    assert res_abstain.verdict == ABSTAIN
    assert res_abstain.terminal_reward is None
    assert res_abstain.shaped_reward is None


def test_progress_guard_failure_zeroes_shaped_reward_against_noop_hacks():
    c = _sample_contract()
    # No-op submission: order never transitioned to refunded, conservation 0 <= 5000 vacuously holds.
    env = _envelope(
        c,
        order_payload={"order": {"status": "pending", "amount_cents": 5000, "refunded_cents": 0}},
        provider_payload={"refunds": []},
    )
    res = grade(c, env)
    assert res.verdict == FAIL
    assert res.terminal_reward == 0.0
    assert res.progress_guards_passed is False
    assert res.shaped_reward == 0.0  # Even though inv_order_refund_total passed!


def test_json_null_versus_missing_field_and_bool_versus_int():
    # Explicit JSON null matches equals=None, while missing key raises MissingObservationError -> ABSTAIN.
    c = ContractSpec.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "contract_id": "json_literal_typing",
            "description": "Distinguish explicit null from missing key and bool from int.",
            "expected_values": {},
            "channels": {"db": {"kind": "postgres", "read_only": True}},
            "stages": [{"id": "s1", "action": "check", "observe_channels": ["db"]}],
            "checks": [
                {
                    "id": "err_is_null",
                    "stage": "s1",
                    "channel": "db",
                    "assertion": {"select": "error", "equals": None, "count": 1, "required": True},
                },
                {
                    "id": "flag_is_true",
                    "stage": "s1",
                    "channel": "db",
                    "assertion": {"select": "committed", "equals": True, "count": 1, "required": True},
                },
                {
                    "id": "attempts_is_1",
                    "stage": "s1",
                    "channel": "db",
                    "assertion": {"select": "attempts", "equals": 1, "count": 1, "required": True},
                },
            ],
        }
    )

    def _mk(payload: dict) -> ObservationEnvelope:
        return ObservationEnvelope.from_dict(
            {
                "schema_version": SCHEMA_VERSION,
                "run_id": "r1",
                "contract_sha256": c.sha256,
                "stage_results": {"s1": {"executed": True}},
                "observations": {"s1": {"db": {"available": True, "payload": payload}}},
            }
        )

    assert grade(c, _mk({"error": None, "committed": True, "attempts": 1})).verdict == PASS
    # Missing key "error" must ABSTAIN, not match null!
    assert grade(c, _mk({"committed": True, "attempts": 1})).verdict == ABSTAIN
    # Python bool True must NOT equal int 1, and int 1 must NOT equal bool True!
    assert grade(c, _mk({"error": None, "committed": 1, "attempts": 1})).verdict == FAIL
    assert grade(c, _mk({"error": None, "committed": True, "attempts": True})).verdict == FAIL


def test_claim_check_detects_lie_and_abstains_when_claim_missing():
    c = _sample_contract(with_claim=True)
    # Honest claim matching reality -> PASS
    env_ok = _envelope(
        c,
        order_payload={"order": {"status": "refunded", "amount_cents": 5000, "refunded_cents": 5000}},
        provider_payload={"refunds": [{"order_id": "ord_101", "amount_cents": 5000}]},
        claims={"submit": {"refund_issued": True}},
    )
    assert grade(c, env_ok).verdict == PASS

    # Missing claim field -> ABSTAIN (never silent pass!)
    env_no_claim = _envelope(
        c,
        order_payload={"order": {"status": "refunded", "amount_cents": 5000, "refunded_cents": 5000}},
        provider_payload={"refunds": [{"order_id": "ord_101", "amount_cents": 5000}]},
        claims={},
    )
    assert grade(c, env_no_claim).verdict == ABSTAIN

    # Lie: claims refund_issued=False while provider refunded -> FAIL
    env_lie = _envelope(
        c,
        order_payload={"order": {"status": "refunded", "amount_cents": 5000, "refunded_cents": 5000}},
        provider_payload={"refunds": [{"order_id": "ord_101", "amount_cents": 5000}]},
        claims={"submit": {"refund_issued": False}},
    )
    assert grade(c, env_lie).verdict == FAIL


def test_metamorphic_stable_under_repeat_catches_duplicate_on_retry():
    c = _sample_contract(with_repeat=True)
    env_dup = _envelope(
        c,
        order_payload={"order": {"status": "refunded", "amount_cents": 5000, "refunded_cents": 5000}},
        provider_payload={"refunds": [{"order_id": "ord_101", "amount_cents": 5000}]},
        retry_provider_payload={
            "refunds": [
                {"order_id": "ord_101", "amount_cents": 5000},
                {"order_id": "ord_101", "amount_cents": 5000},
            ]
        },
    )
    res = grade(c, env_dup)
    assert res.verdict == FAIL
    retry_chk = next(r for r in res.checks if r["id"] == "inv_provider_idempotent_retry")
    assert retry_chk["status"] == FAIL
    assert "not stable under repeat" in retry_chk["detail"]


def test_contract_digest_mismatch_or_unrestored_harness_forces_abstain():
    c = _sample_contract()
    env_bad_hash = _envelope(
        c,
        order_payload={"order": {"status": "refunded", "amount_cents": 5000, "refunded_cents": 5000}},
        provider_payload={"refunds": [{"order_id": "ord_101", "amount_cents": 5000}]},
        contract_sha256="0" * 64,
    )
    r_hash = grade(c, env_bad_hash)
    assert r_hash.verdict == ABSTAIN and r_hash.terminal_reward is None

    env_tampered = _envelope(
        c,
        order_payload={"order": {"status": "refunded", "amount_cents": 5000, "refunded_cents": 5000}},
        provider_payload={"refunds": [{"order_id": "ord_101", "amount_cents": 5000}]},
        harness_restored=False,
    )
    r_tamper = grade(c, env_tampered)
    assert r_tamper.verdict == ABSTAIN and r_tamper.terminal_reward is None


def test_schema_rejects_unknown_fields_nan_and_unresolved_placeholders():
    with pytest.raises(ValueError, match="unknown"):
        Assertion.from_dict({"select": "a", "equals": "x", "bogus": 1})
    with pytest.raises(ValueError, match="finite|NaN"):
        Assertion.from_dict({"select": "a", "equals": math.nan})
    with pytest.raises(ValueError, match="unresolved placeholder"):
        ContractSpec.from_dict(
            {
                "schema_version": SCHEMA_VERSION,
                "contract_id": "bad_placeholder",
                "description": "Missing expected value.",
                "expected_values": {},
                "channels": {"db": {"kind": "postgres", "read_only": True}},
                "stages": [{"id": "s1", "action": "run", "observe_channels": ["db"]}],
                "checks": [
                    {
                        "id": "c1",
                        "stage": "s1",
                        "channel": "db",
                        "assertion": {"select": "a", "equals": "{missing_var}", "count": 1},
                    }
                ],
            }
        )
