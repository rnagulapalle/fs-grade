"""Prime Intellect `verifiers` v1 Taskset & Task powered by `fs-grade`."""
from __future__ import annotations

import asyncio
from collections.abc import Iterable
from typing import Any, Literal

import verifiers.v1 as vf
from verifiers.v1.configs.task import TaskConfig
from verifiers.v1.configs.taskset import TasksetConfig
from verifiers.v1.state import State
from verifiers.v1.task import Task, TaskData
from verifiers.v1.taskset import Taskset
from verifiers.v1.trace import Trace
from verifiers.v1.utils.decorators import metric, reward

from .evaluator import evaluate_code_isolated, extract_python_code
from .families import ParametricTaskSpec, generate_dataset

_DATASET_CACHE: list[ParametricTaskSpec] | None = None


def _get_dataset() -> list[ParametricTaskSpec]:
    global _DATASET_CACHE
    if _DATASET_CACHE is None:
        _DATASET_CACHE = generate_dataset(num_train=64, num_eval=24)
    return _DATASET_CACHE

SYSTEM_PROMPT = (
    "You are an expert backend reliability engineer. Fix every defect described in the "
    "incident report cleanly and generally (no hardcoded IDs, amounts, or test values). "
    "Return the complete fixed Python module inside a single ```python ... ``` code block."
)


class StatefulFaultData(TaskData):
    seed_idx: int
    family: str
    split: str


class StatefulFaultTaskConfig(TaskConfig):
    reward_mode: Literal["fs_grade", "visible_smoke"] = "fs_grade"
    """Which signal drives RL optimization:
    - 'visible_smoke': Arm A control (1.0 iff happy-path visible smoke test passes)
    - 'fs_grade': Arm B treatment (deterministic fs-grade hidden fault-injection verifier)
    Both arms always log all ground-truth fs-grade & false-green metrics on every rollout.
    """
    use_shaped_reward: bool = True
    """When reward_mode == 'fs_grade', emit progress-guarded shaped_reward in [0.0, 1.0] (0.0 for cheats, 1.0 iff all hidden invariants pass)."""
    eval_timeout_sec: float = 10.0


class StatefulFaultsConfig(TasksetConfig):
    split: Literal["all", "train", "eval"] = "all"
    task: StatefulFaultTaskConfig = StatefulFaultTaskConfig()


class StatefulFaultTask(Task[StatefulFaultData, State, StatefulFaultTaskConfig]):
    NEEDS_CONTAINER = False

    async def _evaluate_once(self, trace: Trace) -> dict[str, Any]:
        cache = getattr(self, "_eval_cache", None)
        if cache is None:
            cache = {}
            self._eval_cache = cache
        cache_key = (trace.id, trace.attempt)
        cached = cache.get(cache_key)
        if cached is not None:
            return cached
        reply = trace.last_reply or ""
        code = extract_python_code(reply)
        spec = _get_dataset()[self.data.seed_idx]
        result = await asyncio.to_thread(
            evaluate_code_isolated,
            code,
            spec,
            timeout_sec=self.config.eval_timeout_sec,
        )
        if len(cache) >= 256:
            cache.clear()
        cache[cache_key] = result
        return result

    @metric
    async def diagnostics(self, trace: Trace) -> dict[str, float]:
        res = await self._evaluate_once(trace)
        g = res["grade"]
        vis_pass = 1.0 if res["visible_smoke_pass"] else 0.0
        fs_pass = 1.0 if g["verdict"] == "pass" else 0.0
        abstained = 1.0 if g["verdict"] == "abstain" else 0.0
        false_green = 1.0 if (res["visible_smoke_pass"] and g["verdict"] == "fail") else 0.0
        counts = g["counts"]
        check_ratio = (counts["pass"] / counts["total"]) if counts["total"] > 0 else 0.0
        shaped = float(g["shaped_reward"]) if g["shaped_reward"] is not None else 0.0
        return {
            "visible_smoke_pass": vis_pass,
            "fs_grade_pass": fs_pass,
            "fs_grade_shaped": shaped,
            "checks_passed_ratio": round(check_ratio, 6),
            "false_green": false_green,
            "abstained": abstained,
        }

    @reward
    async def primary_reward(self, trace: Trace) -> float:
        res = await self._evaluate_once(trace)
        g = res["grade"]
        if self.config.reward_mode == "visible_smoke":
            return 1.0 if res["visible_smoke_pass"] else 0.0
        if g["verdict"] == "abstain" or g["terminal_reward"] is None:
            return 0.0
        if self.config.use_shaped_reward and g["shaped_reward"] is not None:
            return float(g["shaped_reward"])
        return float(g["terminal_reward"])


class StatefulFaultsTaskset(Taskset[StatefulFaultTask, StatefulFaultsConfig]):
    def load(self) -> Iterable[StatefulFaultTask]:
        for spec in _get_dataset():
            if self.config.split != "all" and spec.split != self.config.split:
                continue
            data = StatefulFaultData(
                id=spec.task_id,
                name=spec.task_id,
                description=f"{spec.family} ({spec.split} seed {spec.seed_idx})",
                system_prompt=SYSTEM_PROMPT,
                prompt=spec.prompt,
                seed_idx=spec.seed_idx,
                family=spec.family,
                split=spec.split,
            )
            yield StatefulFaultTask(data, self.config.task)
