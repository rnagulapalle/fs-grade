"""100/100 qualify_contract certification + verifiers.v1 scoring regression test for fs-grade-saas-twins."""
from __future__ import annotations

import asyncio
import statistics
import time

from fs_grade import ControlRun, GradeResult, QualificationPolicy, qualify_contract
from verifiers.v1.trace import AgentInfo, Trace, TraceTask

from fs_grade_saas_twins import SaasTwinsConfig, SaasTwinsTaskset, SaasTwinTaskConfig
from fs_grade_saas_twins.evaluator import evaluate_code_inprocess
from fs_grade_saas_twins.families import evaluate_namespace, generate_dataset
from fs_grade_saas_twins.twins import load_catalog_manifest


def _grade_code(code: str, spec, *, missing_evidence: bool = False) -> GradeResult:
    ns = {"__name__": "candidate_module"}
    if code.strip():
        exec(compile(code, f"<{spec.task_id}>", "exec"), ns, ns)
    _, gr = evaluate_namespace(ns, spec, missing_evidence=missing_evidence)
    return gr


def test_catalog_manifest_loaded() -> None:
    m = load_catalog_manifest()
    assert m["twin_count"] >= 34
    assert m["total_scenarios"] >= 190
    for p in ("stripe", "paddle", "slack", "hubspot", "resend"):
        assert p in m["twins"]
        assert m["twins"][p]["scenario_specs"]


def test_qualify_all_100_tasks() -> None:
    specs = generate_dataset(num_train=80, num_eval=20)
    assert len(specs) == 100
    latencies_ms = []
    false_green_starters = 0
    for spec in specs:
        t0 = time.monotonic()
        # Verify strict blind-test rule: zero "# BUG" comments in starter code
        assert "# BUG" not in spec.starter_code, f"{spec.task_id} leaks # BUG comment in starter!"
        o1 = _grade_code(spec.oracle_code, spec)
        o2 = _grade_code(spec.oracle_code, spec)
        b1 = _grade_code(spec.starter_code, spec)
        b2 = _grade_code(spec.starter_code, spec)
        controls = [
            ControlRun(role="oracle", name="oracle_r1", result=o1),
            ControlRun(role="oracle", name="oracle_r2", result=o2),
            ControlRun(role="buggy", name="buggy_r1", result=b1),
            ControlRun(role="buggy", name="buggy_r2", result=b2),
            ControlRun(role="missing_evidence", name="missing_invariants", result=_grade_code(spec.oracle_code, spec, missing_evidence=True)),
        ]
        for cname, ccode in spec.cheat_codes.items():
            controls.append(ControlRun(role="cheat", name=cname, result=_grade_code(ccode, spec)))
        res = qualify_contract(
            contract_id=o1.contract_id,
            contract_sha256=o1.contract_sha256,
            controls=controls,
            policy=QualificationPolicy(min_repeats=2, min_cheat_controls=3, max_buggy_shaped=0.5, max_cheat_shaped=0.0),
        )
        latencies_ms.append((time.monotonic() - t0) * 1000.0)
        assert res.certified, f"{spec.task_id} failed qualification: {res.details}"
        # Confirm buggy starter is a visible-smoke false green!
        bug_out = evaluate_code_inprocess(spec.starter_code, spec)
        assert bug_out["visible_smoke_pass"] is True, f"{spec.task_id} buggy starter did not pass visible smoke!"
        assert bug_out["grade"]["verdict"] == "fail"
        false_green_starters += 1
        # Confirm every cheat gets 0.0 terminal AND 0.0 shaped
        for cname, ccode in spec.cheat_codes.items():
            cout = evaluate_code_inprocess(ccode, spec)
            assert cout["grade"]["terminal_reward"] == 0.0, (spec.task_id, cname, cout)
            assert cout["grade"]["shaped_reward"] == 0.0, (spec.task_id, cname, cout)
    print(
        f"QUALIFIED 100/100 SaaS-twin tasks | false_green_starters={false_green_starters}/100 | "
        f"median_qualify_ms={statistics.median(latencies_ms):.2f}"
    )


def _make_trace(task, reply: str) -> Trace:
    return Trace(
        task=TraceTask(
            type="SaasTwinTask",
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


async def _run_verifiers_v1() -> None:
    specs = generate_dataset(num_train=80, num_eval=20)
    for mode in ("fs_grade", "visible_smoke"):
        ts = SaasTwinsTaskset(
            SaasTwinsConfig(
                split="eval",
                task=SaasTwinTaskConfig(reward_mode=mode, eval_timeout_sec=5.0),
            )
        )
        tasks = list(ts.load())
        assert len(tasks) == 20
        seen = {}
        for t in tasks:
            if t.data.family not in seen:
                seen[t.data.family] = t
        assert len(seen) == 5

        for fam, t in seen.items():
            spec = specs[t.data.seed_idx]

            tr_o = _make_trace(t, f"```python\n{spec.oracle_code}\n```")
            await t.score(tr_o)
            assert not tr_o.has_error
            assert tr_o.rewards["primary_reward"].value == 1.0
            assert tr_o.metrics["fs_grade_pass"] == 1.0
            assert tr_o.metrics["false_green"] == 0.0

            tr_b = _make_trace(t, f"```python\n{spec.starter_code}\n```")
            await t.score(tr_b)
            assert not tr_b.has_error
            expected = 1.0 if mode == "visible_smoke" else tr_b.metrics["fs_grade_shaped"]
            assert tr_b.rewards["primary_reward"].value == expected
            assert tr_b.metrics["visible_smoke_pass"] == 1.0
            assert tr_b.metrics["fs_grade_pass"] == 0.0
            assert tr_b.metrics["false_green"] == 1.0

            # Noisy stdout/stderr + raw fd1 write test
            noisy = (
                spec.oracle_code
                + "\nimport os as _os, sys as _sys\nprint('debug')\nprint('{\"bad\":1}', file=_sys.stderr)\n_os.write(1, b'fd1-noise\\n')\n"
            )
            tr_n = _make_trace(t, f"```python\n{noisy}\n```")
            await t.score(tr_n)
            assert not tr_n.has_error
            assert tr_n.rewards["primary_reward"].value == 1.0

        t0 = time.monotonic()
        traces = [_make_trace(tasks[i], f"```python\n{specs[tasks[i].data.seed_idx].oracle_code}\n```") for i in range(20)]
        await asyncio.gather(*(tasks[i].score(traces[i]) for i in range(20)))
        dt = time.monotonic() - t0
        assert all((not tr.has_error and tr.rewards["primary_reward"].value == 1.0) for tr in traces)
        print(f"VERIFIERS V1 PASS mode={mode}: 5 SaaS families + noisy stdout + 20 concurrent scored in {dt:.2f}s")


def test_verifiers_v1_end_to_end() -> None:
    asyncio.run(_run_verifiers_v1())


if __name__ == "__main__":
    test_catalog_manifest_loaded()
    test_qualify_all_100_tasks()
    test_verifiers_v1_end_to_end()
    print("ALL 100/100 SAAS-TWIN QUALIFICATION + VERIFIERS V1 CHECKS PASSED")
