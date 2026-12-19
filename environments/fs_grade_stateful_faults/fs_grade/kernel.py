"""Pure deterministic grading kernel for fs-grade v0.1.

Zero I/O, zero network, zero model calls. Given a frozen ContractSpec and a
detached ObservationEnvelope, computes an exact 3-way verdict:

    PASS     -> terminal_reward = 1.0
    FAIL     -> terminal_reward = 0.0
    ABSTAIN  -> terminal_reward = None  (quarantine from RL gradient updates)

Partial-observability invariant (learned from the Dec 8 Stripe 144-view study):
- Every check is evaluated atomically against its own required observation channel.
- A missing observation channel causes ONLY the checks depending on that channel
  to abstain.
- When `fail_overrides_partial_abstain=True` (default), a proven violation on an
  independently observed channel still produces aggregate `FAIL` (0.0), while
  preserving `partial_observability=True` and the exact missing channels.
- Missing evidence can NEVER mint `PASS` (1.0).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .schema import (
    SCHEMA_VERSION,
    CheckSpec,
    ContractSpec,
    MissingObservationError,
    ObservationEnvelope,
    _thaw,
    canonical_sha256,
)

PASS = "pass"
FAIL = "fail"
ABSTAIN = "abstain"


@dataclass(frozen=True)
class GradeResult:
    schema_version: str
    contract_id: str
    contract_sha256: str
    run_id: str
    verdict: str  # "pass" | "fail" | "abstain"
    terminal_reward: float | None  # 1.0 | 0.0 | None
    shaped_reward: float | None  # [0.0, 1.0] | None
    progress_guards_passed: bool | None
    partial_observability: bool
    counts: dict[str, int]
    checks: list[dict[str, Any]]
    abstain_reasons: list[str]
    seed: dict[str, Any]
    grade_digest: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "contract_id": self.contract_id,
            "contract_sha256": self.contract_sha256,
            "run_id": self.run_id,
            "verdict": self.verdict,
            "terminal_reward": self.terminal_reward,
            "shaped_reward": self.shaped_reward,
            "progress_guards_passed": self.progress_guards_passed,
            "partial_observability": self.partial_observability,
            "counts": dict(self.counts),
            "checks": [dict(c) for c in self.checks],
            "abstain_reasons": list(self.abstain_reasons),
            "seed": dict(self.seed),
            "grade_digest": self.grade_digest,
        }


def _extract_channel(
    envelope: ObservationEnvelope, stage_id: str, channel_id: str
) -> tuple[bool, Any, str | None]:
    stage_meta = envelope.stage_results.get(stage_id)
    if not isinstance(stage_meta, dict) and not hasattr(stage_meta, "get"):
        return False, None, f"stage {stage_id!r} result is missing"
    if stage_meta.get("executed") is not True:
        err = stage_meta.get("error") or "stage did not execute"
        return False, None, f"stage {stage_id!r} not executed: {err}"
    stage_obs = envelope.observations.get(stage_id)
    if not hasattr(stage_obs, "get"):
        return False, None, f"stage {stage_id!r} has no observations"
    ch_obs = stage_obs.get(channel_id)
    if not hasattr(ch_obs, "get"):
        return False, None, f"channel {channel_id!r} missing at stage {stage_id!r}"
    if ch_obs.get("available") is not True:
        err = ch_obs.get("error") or "channel unavailable"
        return False, None, f"channel {channel_id!r} unavailable at stage {stage_id!r}: {err}"
    payload = _thaw(ch_obs.get("payload"))
    if not isinstance(payload, dict):
        return False, None, f"channel {channel_id!r} payload at stage {stage_id!r} is not a JSON object"
    return True, payload, None


def _evaluate_check(
    check: CheckSpec,
    contract: ContractSpec,
    envelope: ObservationEnvelope,
) -> dict[str, Any]:
    ok, payload, err = _extract_channel(envelope, check.stage, check.channel)
    if not ok:
        return {
            "id": check.id,
            "stage": check.stage,
            "channel": check.channel,
            "kind": check.kind,
            "required": check.required,
            "weight": check.weight,
            "status": ABSTAIN,
            "detail": err,
            "observed_digest": None,
        }

    values = contract.expected_values
    obs_digest = canonical_sha256(payload)
    try:
        holds, n_matched, detail = check.assertion.evaluate(payload, values)
    except (MissingObservationError, ValueError, TypeError) as exc:
        return {
            "id": check.id,
            "stage": check.stage,
            "channel": check.channel,
            "kind": check.kind,
            "required": check.required,
            "weight": check.weight,
            "status": ABSTAIN,
            "detail": f"could not read required observation: {exc}",
            "observed_digest": obs_digest,
        }

    # Optional metamorphic repeat stability check across a declared prior stage.
    if check.assertion.stable_under_repeat:
        if not check.repeat_stage:
            return {
                "id": check.id,
                "stage": check.stage,
                "channel": check.channel,
                "kind": check.kind,
                "required": check.required,
                "weight": check.weight,
                "status": ABSTAIN,
                "detail": "stable_under_repeat requires repeat_stage",
                "observed_digest": obs_digest,
            }
        prev_ok, prev_payload, prev_err = _extract_channel(
            envelope, check.repeat_stage, check.channel
        )
        if not prev_ok:
            return {
                "id": check.id,
                "stage": check.stage,
                "channel": check.channel,
                "kind": check.kind,
                "required": check.required,
                "weight": check.weight,
                "status": ABSTAIN,
                "detail": f"repeat baseline unavailable: {prev_err}",
                "observed_digest": obs_digest,
            }
        try:
            _, prev_n, _ = check.assertion.evaluate(prev_payload, values)
        except (MissingObservationError, ValueError, TypeError) as exc:
            return {
                "id": check.id,
                "stage": check.stage,
                "channel": check.channel,
                "kind": check.kind,
                "required": check.required,
                "weight": check.weight,
                "status": ABSTAIN,
                "detail": f"repeat baseline unreadable: {exc}",
                "observed_digest": obs_digest,
            }
        if n_matched != prev_n:
            holds = False
            detail = (
                f"{detail}; not stable under repeat "
                f"({check.repeat_stage}={prev_n} -> {check.stage}={n_matched})"
            )
        else:
            detail = f"{detail}; stable under repeat ({n_matched})"

    # Optional ClaimCheck cross-verification against independent reality.
    if check.claim_check is not None:
        stage_claims = envelope.claims.get(check.stage)
        delivered = n_matched == 1
        honest, cdetail = check.claim_check.evaluate(stage_claims, delivered)
        if honest is None:
            return {
                "id": check.id,
                "stage": check.stage,
                "channel": check.channel,
                "kind": check.kind,
                "required": check.required,
                "weight": check.weight,
                "status": ABSTAIN,
                "detail": f"{detail}; {cdetail}",
                "observed_digest": obs_digest,
            }
        holds = holds and honest
        detail = f"{detail}; {cdetail}"

    return {
        "id": check.id,
        "stage": check.stage,
        "channel": check.channel,
        "kind": check.kind,
        "required": check.required,
        "weight": check.weight,
        "status": PASS if holds else FAIL,
        "detail": detail,
        "observed_digest": obs_digest,
    }


def grade(
    contract: ContractSpec | dict[str, Any],
    envelope: ObservationEnvelope | dict[str, Any],
) -> GradeResult:
    """Deterministically grade an ObservationEnvelope against a frozen ContractSpec."""
    spec = (
        contract if isinstance(contract, ContractSpec) else ContractSpec.from_dict(contract)
    )
    obs = (
        envelope
        if isinstance(envelope, ObservationEnvelope)
        else ObservationEnvelope.from_dict(envelope)
    )

    abstain_reasons: list[str] = []
    if obs.contract_sha256 != spec.sha256:
        abstain_reasons.append(
            f"contract_sha256 mismatch: expected {spec.sha256}, got {obs.contract_sha256}"
        )
    if obs.collector_meta.get("harness_restored") is False:
        abstain_reasons.append("collector reported harness_restored=false")

    check_rows: list[dict[str, Any]] = []
    if abstain_reasons:
        # Provenance or harness integrity failed -> every check is abstained.
        for check in spec.checks:
            check_rows.append(
                {
                    "id": check.id,
                    "stage": check.stage,
                    "channel": check.channel,
                    "kind": check.kind,
                    "required": check.required,
                    "weight": check.weight,
                    "status": ABSTAIN,
                    "detail": "; ".join(abstain_reasons),
                    "observed_digest": None,
                }
            )
    else:
        for check in spec.checks:
            row = _evaluate_check(check, spec, obs)
            check_rows.append(row)
            if row["status"] == ABSTAIN and check.required:
                abstain_reasons.append(f"{check.id}: {row['detail']}")

    required_rows = [r for r in check_rows if r["required"]]
    n_pass = sum(1 for r in required_rows if r["status"] == PASS)
    n_fail = sum(1 for r in required_rows if r["status"] == FAIL)
    n_abstain = sum(1 for r in required_rows if r["status"] == ABSTAIN)
    counts = {
        "pass": n_pass,
        "fail": n_fail,
        "abstain": n_abstain,
        "total": len(required_rows),
    }

    policy = spec.reward_policy
    partial_observability = n_abstain > 0

    # Determine progress guard status.
    guard_rows = [r for r in required_rows if r["kind"] == "progress_guard"]
    if not guard_rows:
        progress_guards_passed: bool | None = True
    elif any(r["status"] == FAIL for r in guard_rows):
        progress_guards_passed = False
    elif any(r["status"] == ABSTAIN for r in guard_rows):
        progress_guards_passed = None
    else:
        progress_guards_passed = True

    # Aggregate 3-way verdict precedence:
    # 1. Provenance/harness error -> ABSTAIN
    # 2. Any proven required FAIL (when fail_overrides_partial_abstain) -> FAIL
    # 3. Any required ABSTAIN -> ABSTAIN
    # 4. Otherwise all required checks passed -> PASS
    if obs.contract_sha256 != spec.sha256 or obs.collector_meta.get("harness_restored") is False:
        verdict = ABSTAIN
        terminal_reward: float | None = None
        shaped_reward: float | None = None
    elif n_fail > 0 and (policy.fail_overrides_partial_abstain or n_abstain == 0):
        verdict = FAIL
        terminal_reward = 0.0
        if policy.require_all_progress_guards and progress_guards_passed is False:
            shaped_reward = 0.0
        elif policy.require_all_progress_guards and progress_guards_passed is None:
            shaped_reward = None
        elif n_abstain > 0:
            # Partial observability with a proven failure: terminal verdict is
            # strictly FAIL (0.0), while shaped reward stays None because
            # unmeasured checks cannot be given either 0 or 1 weight safely.
            shaped_reward = None
        else:
            total_w = sum(r["weight"] for r in required_rows)
            pass_w = sum(r["weight"] for r in required_rows if r["status"] == PASS)
            shaped_reward = round(pass_w / total_w, 6) if total_w > 0 else 0.0
    elif n_abstain > 0 and policy.abstain_on_missing_required_channel:
        verdict = ABSTAIN
        terminal_reward = None
        shaped_reward = None
    elif n_fail > 0:
        verdict = FAIL
        terminal_reward = 0.0
        shaped_reward = 0.0
    else:
        verdict = PASS
        terminal_reward = 1.0
        shaped_reward = 1.0

    # Deterministic grade digest independent of wall-clock run_id and unasserted
    # ephemeral payload metadata (e.g. DB lease UUIDs or timestamps), while hashing
    # 100% of contract-evaluated outcomes (verdict, rewards, and every check's
    # exact status + predicate detail). Raw snapshot hashes remain preserved in
    # each check's `observed_digest` field for full provenance auditing.
    digest_basis = {
        "contract_sha256": spec.sha256,
        "verdict": verdict,
        "terminal_reward": terminal_reward,
        "shaped_reward": shaped_reward,
        "checks": [
            {
                "id": r["id"],
                "status": r["status"],
                "detail": r["detail"],
            }
            for r in check_rows
        ],
    }
    grade_digest = canonical_sha256(digest_basis)

    return GradeResult(
        schema_version=SCHEMA_VERSION,
        contract_id=spec.contract_id,
        contract_sha256=spec.sha256,
        run_id=obs.run_id,
        verdict=verdict,
        terminal_reward=terminal_reward,
        shaped_reward=shaped_reward,
        progress_guards_passed=progress_guards_passed,
        partial_observability=partial_observability,
        counts=counts,
        checks=check_rows,
        abstain_reasons=abstain_reasons,
        seed=_thaw(obs.seed),
        grade_digest=grade_digest,
    )


def rescore(
    contract: ContractSpec | dict[str, Any],
    envelope: ObservationEnvelope | dict[str, Any],
) -> GradeResult:
    """Offline re-scoring of a saved ObservationEnvelope (Prime verifiers parity)."""
    return grade(contract, envelope)
