"""Prime Intellect `verifiers` v1 (`0.4.1`) adapter.

Provides:
- `make_verifiers_rubric(contract)` -> pure deterministic rubric function
  returning `(reward: float | None, metrics: dict)` suitable for `verifiers`
  `Rubric` / `HarborTaskset`.
- `rescore_trajectory(contract, envelope)` -> zero-re-execution offline rescore
  for `Task.rescore` workflows.
"""
from __future__ import annotations

from collections.abc import Callable
from typing import Any

from ..kernel import ABSTAIN, GradeResult, grade, rescore
from ..schema import ContractSpec, ObservationEnvelope


def make_verifiers_rubric(
    contract: ContractSpec | dict[str, Any],
) -> Callable[[ObservationEnvelope | dict[str, Any]], tuple[float | None, dict[str, Any]]]:
    """Build a pure deterministic verifier callable for Prime `verifiers` v1."""
    spec = (
        contract if isinstance(contract, ContractSpec) else ContractSpec.from_dict(contract)
    )

    def _rubric(
        envelope: ObservationEnvelope | dict[str, Any],
    ) -> tuple[float | None, dict[str, Any]]:
        result = grade(spec, envelope)
        metrics = {
            "verdict": result.verdict,
            "abstained": 1.0 if result.verdict == ABSTAIN else 0.0,
            "shaped_reward": result.shaped_reward,
            "passed_checks": result.counts["pass"],
            "failed_checks": result.counts["fail"],
            "abstained_checks": result.counts["abstain"],
            "partial_observability": 1.0 if result.partial_observability else 0.0,
            "grade_digest": result.grade_digest,
        }
        return result.terminal_reward, metrics

    return _rubric


def rescore_trajectory(
    contract: ContractSpec | dict[str, Any],
    envelope: ObservationEnvelope | dict[str, Any],
) -> GradeResult:
    """Offline deterministic rescore of a saved rollout ObservationEnvelope."""
    return rescore(contract, envelope)
