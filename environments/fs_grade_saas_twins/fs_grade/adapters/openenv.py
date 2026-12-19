"""OpenEnv 0.13.0 adapter.

Maps a GradeResult to OpenEnv's step/terminal payload where:
- `reward` is `1.0` (PASS), `0.0` (FAIL), or `None` (ABSTAIN -> quarantine).
- `info` carries the full verifiable receipt + grade digest + shaped_reward.
"""
from __future__ import annotations

from typing import Any

from ..kernel import ABSTAIN, GradeResult


def to_openenv_step(result: GradeResult) -> dict[str, Any]:
    return {
        "reward": None if result.verdict == ABSTAIN else result.terminal_reward,
        "done": True,
        "info": {
            "verdict": result.verdict,
            "shaped_reward": result.shaped_reward,
            "progress_guards_passed": result.progress_guards_passed,
            "partial_observability": result.partial_observability,
            "abstain": result.verdict == ABSTAIN,
            "abstain_reasons": list(result.abstain_reasons),
            "counts": dict(result.counts),
            "contract_id": result.contract_id,
            "contract_sha256": result.contract_sha256,
            "grade_digest": result.grade_digest,
        },
    }
