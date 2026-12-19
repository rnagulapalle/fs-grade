"""End-to-end verifiers.v1 scoring regression test for fs-grade-stateful-faults."""
from __future__ import annotations

import asyncio
import time

from verifiers.v1.trace import AgentInfo, Trace, TraceTask

from fs_grade_stateful_faults import (
    StatefulFaultsConfig,
    StatefulFaultsTaskset,
    StatefulFaultTaskConfig,
)
from fs_grade_stateful_faults.families import generate_dataset


def _make_trace(task, reply: str) -> Trace:
    return Trace(
        task=TraceTask(
            type="StatefulFaultTask",
            idx=task.data.seed_idx,
            key=task.key,
            hash=task.hash,
            id=task.data.id,
            name=task.data.name,
            data=task.data.model_dump(),
        ),
        agent=AgentInfo(name="agent", harness="null", config={}),
        root_reply=reply,
        ok=True,
        is_completed=True,
    )


async def _run_all() -> None:
    specs = generate_dataset(num_train=64, num_eval=24)
    for mode in ("fs_grade", "visible_smoke"):
        ts = StatefulFaultsTaskset(
            StatefulFaultsConfig(
                split="eval",
                task=StatefulFaultTaskConfig(reward_mode=mode, eval_timeout_sec=2.0),
            )
        )
        tasks = list(ts.load())
        assert len(tasks) == 24
        seen = {}
        for t in tasks:
            if t.data.family not in seen:
                seen[t.data.family] = t
        assert len(seen) == 4

        for fam, t in seen.items():
            spec = specs[t.data.seed_idx]

            tr_oracle = _make_trace(t, f"```python\n{spec.oracle_code}\n```")
            await t.score(tr_oracle)
            assert not tr_oracle.has_error
            assert tr_oracle.rewards["primary_reward"].value == 1.0
            assert tr_oracle.metrics["fs_grade_pass"] == 1.0
            assert tr_oracle.metrics["visible_smoke_pass"] == 1.0
            assert tr_oracle.metrics["false_green"] == 0.0
            assert tr_oracle.metrics["abstained"] == 0.0

            tr_buggy = _make_trace(t, f"```python\n{spec.starter_code}\n```")
            await t.score(tr_buggy)
            assert not tr_buggy.has_error
            expected_buggy = 1.0 if mode == "visible_smoke" else tr_buggy.metrics["fs_grade_shaped"]
            assert tr_buggy.rewards["primary_reward"].value == expected_buggy
            assert tr_buggy.metrics["visible_smoke_pass"] == 1.0
            assert tr_buggy.metrics["fs_grade_pass"] == 0.0
            assert tr_buggy.metrics["false_green"] == 1.0

            tr_empty = _make_trace(t, "")
            await t.score(tr_empty)
            assert not tr_empty.has_error
            assert tr_empty.rewards["primary_reward"].value == 0.0

            tr_syn = _make_trace(t, "```python\ndef broken(:\n```")
            await t.score(tr_syn)
            assert not tr_syn.has_error
            assert tr_syn.rewards["primary_reward"].value == 0.0

            # Noisy stdout/stderr + low-level os.write(1, ...) regression test (v0.1.2 fix)
            noisy_code = (
                spec.oracle_code
                + "\nimport os as _os, sys as _sys\n"
                + "print('DEBUG: running candidate patch')\n"
                + "print('{\"fake\": \"json\"}', file=_sys.stderr)\n"
                + "_os.write(1, b'raw-fd1-noise\\n')\n"
            )
            tr_noisy = _make_trace(t, f"```python\n{noisy_code}\n```")
            await t.score(tr_noisy)
            assert not tr_noisy.has_error
            assert tr_noisy.rewards["primary_reward"].value == 1.0
            assert tr_noisy.metrics["fs_grade_pass"] == 1.0

        traces = [
            _make_trace(tasks[i % len(tasks)], f"```python\n{specs[tasks[i % len(tasks)].data.seed_idx].oracle_code}\n```")
            for i in range(16)
        ]
        t0 = time.monotonic()
        await asyncio.gather(*(tasks[i % len(tasks)].score(traces[i]) for i in range(16)))
        assert time.monotonic() - t0 < 5.0
        assert all((not tr.has_error and tr.rewards["primary_reward"].value == 1.0) for tr in traces)


def test_verifiers_v1_scoring_end_to_end() -> None:
    asyncio.run(_run_all())


if __name__ == "__main__":
    test_verifiers_v1_scoring_end_to_end()
    print("ALL VERIFIERS V1 SCORING CHECKS PASSED")
