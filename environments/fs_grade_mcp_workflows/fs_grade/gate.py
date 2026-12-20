"""Pure honest-green gate for paired before/after and RL evaluation runs.

Preserves exact FetchSandbox proof_gate.py semantics:
- exit_code == 0 -> HELD
- exit_code == 1 -> VIOLATED
- exit_code >= 2 or < 0 or unavailable -> INCONCLUSIVE (never a false pass or fail)
- PROVEN requires a measured VIOLATED -> HELD flip on the real code.
"""
from __future__ import annotations

from typing import Any

HELD = "held"
VIOLATED = "violated"
INCONCLUSIVE = "inconclusive"

PROVEN = "proven"
FIX_INCOMPLETE = "fix_incomplete"
NOT_REPRODUCED = "not_reproduced"
UNPROVEN_UNAVAILABLE = "unproven_unavailable"
SELF_REPORTED = "self_reported"

_REASON = {
    PROVEN: "Reproduced on real code, then verified fixed on real code.",
    FIX_INCOMPLETE: "Reproduced on real code, but the fix did not hold.",
    NOT_REPRODUCED: "Ran real code, but the failure did not reproduce.",
    UNPROVEN_UNAVAILABLE: "Could not measure real code — diagnosed, not proven.",
}


def self_reported_verdict(reference: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "state": SELF_REPORTED,
        "green_allowed": False,
        "ran_real_code": False,
        "reproduced": None,
        "verified": None,
        "label": "self-reported — not independently proven",
        "reason": "Self-reported before/after cannot mint green without an independent measured flip.",
        "reference_advisory": reference is not None,
    }


def classify_run(run: dict[str, Any] | None) -> str:
    if not run or not run.get("available"):
        return INCONCLUSIVE
    code = run.get("exit_code")
    if code == 0:
        return HELD
    if code == 1:
        return VIOLATED
    return INCONCLUSIVE


def gate_verdict(
    buggy: dict[str, Any] | None,
    fixed: dict[str, Any] | None,
    reference: dict[str, Any] | None = None,
) -> dict[str, Any]:
    b = classify_run(buggy)
    f = classify_run(fixed)
    ran_real_code = b != INCONCLUSIVE and f != INCONCLUSIVE

    if b == INCONCLUSIVE or f == INCONCLUSIVE:
        state = UNPROVEN_UNAVAILABLE
    elif b == VIOLATED and f == HELD:
        state = PROVEN
    elif b == VIOLATED and f == VIOLATED:
        state = FIX_INCOMPLETE
    else:
        state = NOT_REPRODUCED

    return {
        "state": state,
        "green_allowed": state == PROVEN,
        "ran_real_code": ran_real_code,
        "reproduced": b == VIOLATED,
        "verified": f == HELD,
        "label": "ran real code" if ran_real_code else "diagnosed — not run on real code",
        "reason": _REASON[state],
        "reference_advisory": reference is not None,
    }
