"""Harbor 0.28.0 verifier adapter.

Harbor convention (verified directly against `harbor/verifier/verifier.py` in Harbor 0.28.0):
- Verifier runs inside a separate container (`environment_mode = "separate"`).
- On decisive PASS (`1.0`) or FAIL (`0.0`), writes `/logs/verifier/reward.json`
  containing **strictly finite numeric (`int | float`) metrics** (Harbor 0.28.0 raises
  `VerifierOutputParseError` on any string/non-numeric value in `reward.json`) and
  writes the full structured proof (`verdict`, `contract_sha256`, `grade_digest`,
  per-check breakdown, and any non-numeric `extra_metrics`) to
  `/logs/verifier/fs_grade_proof.json`, then exits 0.
- On ABSTAIN (`terminal_reward is None`), writes `/logs/verifier/fs_grade_proof.json`
  for diagnosis, **omits** `reward.json` (and removes any stale `reward.json`),
  and returns exit code 2 so Harbor / OpenEnv surfaces `reward = None` and
  quarantines the rollout instead of feeding a fake `0.0` into RL gradients.
"""
from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

from ..kernel import ABSTAIN, GradeResult


def _is_finite_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def write_harbor_artifacts(
    result: GradeResult,
    verifier_log_dir: str | Path = "/logs/verifier",
    *,
    extra_metrics: dict[str, Any] | None = None,
) -> int:
    """Write Harbor verifier logs and return the process exit code (0 decisive, 2 abstain)."""
    out_dir = Path(verifier_log_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    proof_payload = result.to_dict()
    if extra_metrics:
        proof_payload["extra_metrics"] = dict(extra_metrics)
    proof_path = out_dir / "fs_grade_proof.json"
    proof_path.write_text(
        json.dumps(proof_payload, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )

    reward_path = out_dir / "reward.json"
    if result.verdict == ABSTAIN or result.terminal_reward is None:
        if reward_path.exists():
            reward_path.unlink()
        return 2

    payload: dict[str, int | float] = {
        "reward": float(result.terminal_reward),
        "shaped_reward": float(result.shaped_reward) if result.shaped_reward is not None else 0.0,
        "progress_guards_passed": 1 if result.progress_guards_passed else 0,
        "partial_observability": 1 if result.partial_observability else 0,
        "passed_checks": int(result.counts["pass"]),
        "failed_checks": int(result.counts["fail"]),
        "abstained_checks": int(result.counts["abstain"]),
        "total_checks": int(result.counts["total"]),
    }
    if extra_metrics:
        for k, v in extra_metrics.items():
            if k not in payload and _is_finite_number(v):
                payload[k] = v

    reward_path.write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return 0
