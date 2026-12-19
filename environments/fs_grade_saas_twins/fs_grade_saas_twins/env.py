"""Prime Intellect `verifiers v1` Taskset & Task powered by FetchSandbox SaaS twins + fs-grade."""
from __future__ import annotations

import asyncio
from collections.abc import Iterable
from typing import Any, Literal

from verifiers.v1.configs.task import TaskConfig
from verifiers.v1.configs.taskset import TasksetConfig
from verifiers.v1.state import State
from verifiers.v1.task import Task, TaskData
from verifiers.v1.taskset import Taskset
from verifiers.v1.trace import Trace
from verifiers.v1.utils.decorators import metric, reward

from .evaluator import evaluate_code_isolated, extract_python_code
from .families import SaasTwinTaskSpec, generate_dataset

_DATASET_CACHE: list[SaasTwinTaskSpec] | None = None


def _get_dataset() -> list[SaasTwinTaskSpec]:
    global _DATASET_CACHE
    if _DATASET_CACHE is None:
        _DATASET_CACHE = generate_dataset(num_train=80, num_eval=20)
    return _DATASET_CACHE


SYSTEM_PROMPT = (
    "You are an expert backend and SaaS integration reliability engineer. Fix every defect "
    "described in the incident report cleanly and generally (no hardcoded IDs, emails, amounts, "
    "or test values). Return the complete fixed Python module inside a single ```python ... ``` code block."
)


class SaasTwinTaskData(TaskData):
    seed_idx: int
    family: str
    provider: str
    split: str


class SaasTwinTaskConfig(TaskConfig):
    reward_mode: Literal["fs_grade", "visible_smoke"] = "fs_grade"
    use_shaped_reward: bool = True
    eval_timeout_sec: float = 10.0


class SaasTwinsConfig(TasksetConfig):
    split: Literal["all", "train", "eval"] = "all"
    provider: str | None = None
    task: SaasTwinTaskConfig = SaasTwinTaskConfig()


class SaasTwinTask(Task[SaasTwinTaskData, State, SaasTwinTaskConfig]):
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


class SaasTwinsTaskset(Taskset[SaasTwinTask, SaasTwinsConfig]):
    def load(self) -> Iterable[SaasTwinTask]:
        for spec in _get_dataset():
            if self.config.split != "all" and spec.split != self.config.split:
                continue
            if self.config.provider and spec.provider != self.config.provider:
                continue
            data = SaasTwinTaskData(
                id=spec.task_id,
                name=spec.task_id,
                description=f"{spec.provider}/{spec.family} ({spec.split} seed {spec.seed_idx})",
                system_prompt=SYSTEM_PROMPT,
                prompt=spec.prompt,
                seed_idx=spec.seed_idx,
                family=spec.family,
                provider=spec.provider,
                split=spec.split,
            )
            yield SaasTwinTask(data, self.config.task)
