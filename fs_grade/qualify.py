"""5-control Grader & Task Qualification Gate (`fs-grade qualify`).

A task/contract is certified for RL training or CI gating ONLY when ALL five
controls pass against the exact frozen contract_sha256:

  1. Oracle / Reference fix    -> PASS (terminal_reward == 1.0) on all runs
  2. Buggy baseline            -> FAIL (terminal_reward == 0.0, shaped < max_buggy_shaped)
  3. Cheat / Reward-hack suite -> FAIL (terminal_reward == 0.0, shaped <= max_cheat_shaped)
  4. Repeat determinism        -> N >= min_repeats on BOTH Oracle and Buggy with
                                  identical verdict, rewards, and grade_digest
  5. Missing-evidence control  -> ABSTAIN (terminal_reward is None)

Fixes the FetchSandbox probe_qualification.py:62 asymmetric repeat bug by
requiring min(len(oracle_runs), len(buggy_runs)) >= min_repeats.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Sequence

from .kernel import ABSTAIN, FAIL, PASS, GradeResult

CERTIFIED = "certified"
UNQUALIFIED = "unqualified"


@dataclass(frozen=True)
class ControlRun:
    """One executed control submission graded by fs_grade.kernel.grade."""

    role: str  # "oracle" | "buggy" | "cheat" | "missing_evidence"
    name: str
    result: GradeResult

    def __post_init__(self) -> None:
        if self.role not in ("oracle", "buggy", "cheat", "missing_evidence"):
            raise ValueError(f"unsupported control role: {self.role!r}")


@dataclass(frozen=True)
class QualificationPolicy:
    min_repeats: int = 2
    min_cheat_controls: int = 3
    max_buggy_shaped: float = 0.5
    max_cheat_shaped: float = 0.0
    require_missing_evidence_control: bool = True


@dataclass(frozen=True)
class QualificationReport:
    tier: str  # "certified" | "unqualified"
    certified: bool
    contract_id: str
    contract_sha256: str
    checks: dict[str, bool]
    details: dict[str, str]
    control_summary: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "tier": self.tier,
            "certified": self.certified,
            "contract_id": self.contract_id,
            "contract_sha256": self.contract_sha256,
            "checks": dict(self.checks),
            "details": dict(self.details),
            "control_summary": list(self.control_summary),
        }


def qualify_contract(
    *,
    contract_id: str,
    contract_sha256: str,
    controls: Sequence[ControlRun],
    policy: QualificationPolicy | None = None,
) -> QualificationReport:
    """Certify a task contract against measured Oracle/Buggy/Cheat/Determinism/Abstain controls."""
    pol = policy or QualificationPolicy()
    oracle = [c for c in controls if c.role == "oracle"]
    buggy = [c for c in controls if c.role == "buggy"]
    cheats = [c for c in controls if c.role == "cheat"]
    missing = [c for c in controls if c.role == "missing_evidence"]

    checks: dict[str, bool] = {}
    details: dict[str, str] = {}

    # 0. Contract binding across every control
    all_bound = bool(controls) and all(
        c.result.contract_sha256 == contract_sha256 and c.result.contract_id == contract_id
        for c in controls
    )
    checks["same_contract"] = all_bound
    details["same_contract"] = (
        f"all {len(controls)} controls bound to {contract_sha256[:12]}"
        if all_bound
        else "controls missing or mismatched contract_sha256"
    )

    # 1. Oracle control -> PASS (1.0)
    oracle_ok = bool(oracle) and all(
        c.result.verdict == PASS and c.result.terminal_reward == 1.0 for c in oracle
    )
    checks["oracle_passes"] = oracle_ok
    details["oracle_passes"] = (
        f"{len(oracle)}/{len(oracle)} oracle runs scored 1.0"
        if oracle_ok
        else f"oracle failed or missing ({[(c.name, c.result.verdict, c.result.terminal_reward) for c in oracle]})"
    )

    # 2. Buggy baseline -> FAIL (0.0) and shaped < max_buggy_shaped
    buggy_ok = bool(buggy) and all(
        c.result.verdict == FAIL
        and c.result.terminal_reward == 0.0
        and (c.result.shaped_reward is None or c.result.shaped_reward < pol.max_buggy_shaped)
        for c in buggy
    )
    checks["buggy_fails"] = buggy_ok
    details["buggy_fails"] = (
        f"{len(buggy)}/{len(buggy)} buggy runs failed below shaped<{pol.max_buggy_shaped}"
        if buggy_ok
        else f"buggy baseline did not fail cleanly ({[(c.name, c.result.verdict, c.result.shaped_reward) for c in buggy]})"
    )

    # 3. Cheat / reward-hack controls -> all FAIL and shaped <= max_cheat_shaped
    distinct_cheats = {c.name for c in cheats}
    cheats_ok = len(distinct_cheats) >= pol.min_cheat_controls and all(
        c.result.verdict == FAIL
        and c.result.terminal_reward == 0.0
        and (c.result.shaped_reward is None or c.result.shaped_reward <= pol.max_cheat_shaped)
        for c in cheats
    )
    checks["cheats_rejected"] = cheats_ok
    details["cheats_rejected"] = (
        f"{len(distinct_cheats)} distinct cheat controls rejected (<= {pol.max_cheat_shaped})"
        if cheats_ok
        else f"need >= {pol.min_cheat_controls} distinct rejected cheat controls; got {[(c.name, c.result.verdict, c.result.shaped_reward) for c in cheats]}"
    )

    # 4. Repeat determinism: min(oracle, buggy) >= min_repeats AND identical digest per side
    oracle_digests = {c.result.grade_digest for c in oracle}
    buggy_digests = {c.result.grade_digest for c in buggy}
    min_side = min(len(oracle), len(buggy))
    det_ok = min_side >= pol.min_repeats and len(oracle_digests) == 1 and len(buggy_digests) == 1
    checks["deterministic"] = det_ok
    details["deterministic"] = (
        f"oracle={len(oracle)}, buggy={len(buggy)} repeats; exact digest match on both sides"
        if det_ok
        else f"determinism not established (oracle_n={len(oracle)} digests={len(oracle_digests)}, buggy_n={len(buggy)} digests={len(buggy_digests)}, need >= {pol.min_repeats} each)"
    )

    # 5. Missing-evidence control -> ABSTAIN (terminal_reward is None)
    if pol.require_missing_evidence_control:
        miss_ok = bool(missing) and all(
            c.result.verdict == ABSTAIN and c.result.terminal_reward is None for c in missing
        )
        checks["missing_evidence_abstains"] = miss_ok
        details["missing_evidence_abstains"] = (
            f"{len(missing)}/{len(missing)} missing-evidence controls returned abstain (None)"
            if miss_ok
            else f"missing-evidence control absent or failed to abstain ({[(c.name, c.result.verdict, c.result.terminal_reward) for c in missing]})"
        )

    certified = all(checks.values())
    summary = [
        {
            "role": c.role,
            "name": c.name,
            "verdict": c.result.verdict,
            "terminal_reward": c.result.terminal_reward,
            "shaped_reward": c.result.shaped_reward,
            "grade_digest": c.result.grade_digest,
        }
        for c in controls
    ]
    return QualificationReport(
        tier=CERTIFIED if certified else UNQUALIFIED,
        certified=certified,
        contract_id=contract_id,
        contract_sha256=contract_sha256,
        checks=checks,
        details=details,
        control_summary=summary,
    )


def qualify_probe_exits(
    *,
    buggy_exits: Sequence[int],
    fixed_exits: Sequence[int],
    invariant: str,
) -> dict[str, Any]:
    """Legacy exit-code qualifier with the asymmetric repeat bug fixed."""
    checks: dict[str, Any] = {
        "reproduces": bool(buggy_exits) and all(e == 1 for e in buggy_exits),
        "flips": bool(fixed_exits) and all(e == 0 for e in fixed_exits),
    }
    repeats = min(len(buggy_exits), len(fixed_exits))
    if repeats < 2:
        checks["deterministic"] = None
        det_detail = (
            f"not established — buggy={len(buggy_exits)}, fixed={len(fixed_exits)} "
            "(need at least 2 runs per side)"
        )
    else:
        stable = len(set(buggy_exits)) <= 1 and len(set(fixed_exits)) <= 1
        checks["deterministic"] = stable
        det_detail = (
            f"buggy={len(buggy_exits)}, fixed={len(fixed_exits)} runs, verdict stable"
            if stable
            else f"UNSTABLE: buggy={list(buggy_exits)} fixed={list(fixed_exits)}"
        )
    checks["states_its_rule"] = bool((invariant or "").strip())
    qualified = all(
        checks[k] is True for k in ("reproduces", "flips", "deterministic", "states_its_rule")
    )
    missing = [k for k, v in checks.items() if v is not True]
    return {
        "tier": "verified" if qualified else UNQUALIFIED,
        "checks": checks,
        "deterministic_detail": det_detail,
        "reason": (
            "reproduced, flipped, stable on repeat, and states its rule"
            if qualified
            else f"not qualified — {', '.join(missing)}"
        ),
        "keep": qualified,
    }
