"""Pure-stdlib RL signal metrics: unbiased pass@k, GRPO variance, false-green & abstain rates.

Zero third-party dependencies. Designed for evaluating whether a taskset provides
usable RLVR / GRPO gradient signal (non-zero reward variance) without verifier
false greens or infra-flake gradient corruption.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
import math
from typing import Any, Iterable, Sequence

from .kernel import ABSTAIN, FAIL, PASS


def estimate_pass_at_k(n: int, c: int, k: int) -> float | None:
    """Unbiased Chen et al. (2021) pass@k estimator: 1 - C(n - c, k) / C(n, k).

    Returns None if n < k or k <= 0 or n <= 0.
    """
    if n <= 0 or k <= 0 or n < k:
        return None
    if c <= 0:
        return 0.0
    if n - c < k:
        return 1.0
    return 1.0 - (math.comb(n - c, k) / math.comb(n, k))


@dataclass(frozen=True)
class RolloutOutcome:
    task: str
    rollout_id: int
    verdict: str  # "pass" | "fail" | "abstain"
    terminal_reward: float | None
    shaped_reward: float | None = None
    visible_smoke_verdict: str | None = None  # "pass" | "fail" | None


def _classify_rl_signal(effective_n: int, pass_rate: float | None) -> str:
    if effective_n == 0 or pass_rate is None:
        return "unmeasured"
    if pass_rate <= 0.0:
        return "unsolved"
    if pass_rate >= 1.0:
        return "saturated"
    return "high_signal"


def summarize_rl_signal(
    outcomes: Iterable[RolloutOutcome | dict[str, Any]],
    *,
    ks: Sequence[int] = (1, 4, 8),
) -> dict[str, Any]:
    """Aggregate pass@k, GRPO binary reward variance p*(1-p), false-green, and abstain stats.

    Abstained rollouts (terminal_reward is None / verdict == 'abstain') are quarantined
    out of effective pass@k counts and reported explicitly in `abstain_count` / `abstain_rate`
    so infra faults never corrupt RL signal metrics into fake zeros.
    """
    by_task: dict[str, list[RolloutOutcome]] = defaultdict(list)
    for item in outcomes:
        if isinstance(item, RolloutOutcome):
            rec = item
        else:
            rec = RolloutOutcome(
                task=str(item["task"]),
                rollout_id=int(item.get("rollout_id", 0)),
                verdict=str(item.get("verdict") or item.get("fs_grade_verdict") or ABSTAIN),
                terminal_reward=item.get("terminal_reward", item.get("fs_grade_reward")),
                shaped_reward=item.get("shaped_reward", item.get("fs_grade_shaped_reward")),
                visible_smoke_verdict=item.get(
                    "visible_smoke_verdict", item.get("visible_happy_path_verdict")
                ),
            )
        by_task[rec.task].append(rec)

    per_task: dict[str, dict[str, Any]] = {}
    total_rollouts = 0
    total_decisive = 0
    total_pass = 0
    total_fail = 0
    total_abstain = 0
    total_false_greens = 0
    total_fail_with_visible = 0

    for task in sorted(by_task):
        recs = by_task[task]
        n_total = len(recs)
        abstained = [r for r in recs if r.verdict == ABSTAIN or r.terminal_reward is None]
        decisive = [r for r in recs if r.verdict != ABSTAIN and r.terminal_reward is not None]
        passed = [r for r in decisive if r.verdict == PASS]
        failed = [r for r in decisive if r.verdict == FAIL]
        fail_with_vis = [r for r in failed if r.visible_smoke_verdict in (PASS, FAIL)]
        false_greens = [r for r in fail_with_vis if r.visible_smoke_verdict == PASS]

        n_eff = len(decisive)
        c_pass = len(passed)
        p = (c_pass / n_eff) if n_eff > 0 else None
        grpo_var = (p * (1.0 - p)) if p is not None else None

        pass_at_k: dict[str, float | None] = {}
        for k in ks:
            est = estimate_pass_at_k(n_eff, c_pass, k)
            pass_at_k[f"pass@{k}"] = round(est, 6) if est is not None else None

        per_task[task] = {
            "total_rollouts": n_total,
            "decisive_rollouts": n_eff,
            "passed": c_pass,
            "failed": len(failed),
            "abstained": len(abstained),
            "abstain_rate": round(len(abstained) / n_total, 6) if n_total > 0 else 0.0,
            "empirical_pass_rate": round(p, 6) if p is not None else None,
            "grpo_reward_variance": round(grpo_var, 6) if grpo_var is not None else None,
            "rl_signal_class": _classify_rl_signal(n_eff, p),
            "pass_at_k": pass_at_k,
            "false_greens_on_visible_smoke": len(false_greens),
            "failing_with_visible_measured": len(fail_with_vis),
            "false_green_rate_among_failures": (
                round(len(false_greens) / len(fail_with_vis), 6) if fail_with_vis else None
            ),
        }

        total_rollouts += n_total
        total_decisive += n_eff
        total_pass += c_pass
        total_fail += len(failed)
        total_abstain += len(abstained)
        total_false_greens += len(false_greens)
        total_fail_with_visible += len(fail_with_vis)

    macro_pass_at_k: dict[str, float | None] = {}
    for k in ks:
        key = f"pass@{k}"
        vals = [t["pass_at_k"][key] for t in per_task.values() if t["pass_at_k"][key] is not None]
        macro_pass_at_k[key] = round(sum(vals) / len(vals), 6) if vals else None

    signal_counts: dict[str, int] = {"high_signal": 0, "saturated": 0, "unsolved": 0, "unmeasured": 0}
    for t in per_task.values():
        signal_counts[t["rl_signal_class"]] += 1

    return {
        "tasks_count": len(per_task),
        "total_rollouts": total_rollouts,
        "decisive_rollouts": total_decisive,
        "passed": total_pass,
        "failed": total_fail,
        "abstained": total_abstain,
        "abstain_rate": round(total_abstain / total_rollouts, 6) if total_rollouts > 0 else 0.0,
        "macro_pass_at_k": macro_pass_at_k,
        "false_greens_on_visible_smoke": total_false_greens,
        "failing_with_visible_measured": total_fail_with_visible,
        "false_green_rate_among_failures": (
            round(total_false_greens / total_fail_with_visible, 6)
            if total_fail_with_visible > 0
            else None
        ),
        "rl_signal_breakdown": signal_counts,
        "per_task": per_task,
    }
