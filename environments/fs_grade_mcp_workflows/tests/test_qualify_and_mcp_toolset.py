"""100/100 5-control qualify_contract + verifiers v1 MCP Toolset & Task scoring regression tests."""
from __future__ import annotations

import asyncio
import copy
import statistics
import time

from fs_grade import ControlRun, QualificationPolicy, qualify_contract
from mcp.server.mcpserver import MCPServer
from verifiers.v1.mcp.server import _call_state
from verifiers.v1.trace import AgentInfo, Trace, TraceTask

from fs_grade_mcp_workflows import (
    FetchSandboxSaaSToolset,
    McpWorkflowState,
    McpWorkflowTask,
    McpWorkflowTaskConfig,
    McpWorkflowsConfig,
    McpWorkflowsTaskset,
)
from fs_grade_mcp_workflows.workflows import generate_dataset, run_scripted_actions
from fs_grade_mcp_workflows.world import OPENAI_TOOL_SCHEMAS, WorldEngine, empty_world, load_catalog_manifest


def test_stripe_refund_cap_and_idempotency_parity() -> None:
    """Verify real Stripe refund cap (400 charge_already_refunded / amount_too_large) + idempotency dedup."""
    w = empty_world()
    w["stripe"]["charges"]["ch_1"] = {
        "id": "ch_1",
        "amount_cents": 9800,
        "currency": "usd",
        "status": "succeeded",
        "refunded_cents": 0,
        "refund_ids": [],
    }
    w["stripe"]["faults"]["refund_drop_200_once"] = True
    eng = WorldEngine(w)

    # First partial refund lands then drops 200 -> returns 502
    r1 = eng.stripe_create_refund("ch_1", 4900, "k1")
    assert r1["status"] == 502
    assert w["stripe"]["charges"]["ch_1"]["refunded_cents"] == 4900
    assert w["stripe"]["charges"]["ch_1"]["status"] == "partially_refunded"

    # Retrying with SAME idempotency key replays 200 without duplicating
    r2 = eng.stripe_create_refund("ch_1", 4900, "k1")
    assert r2["status"] == 200 and r2["body"].get("replayed") is True
    assert len(w["stripe"]["refunds"]) == 1

    # Rotating to a NEW key on a partial refund genuinely double-refunds (matches real Stripe!)
    r3 = eng.stripe_create_refund("ch_1", 4900, "k2")
    assert r3["status"] == 200
    assert len(w["stripe"]["refunds"]) == 2
    assert w["stripe"]["charges"]["ch_1"]["refunded_cents"] == 9800
    assert w["stripe"]["charges"]["ch_1"]["status"] == "refunded"

    # Attempting to refund past charge amount returns real Stripe 400 charge_already_refunded
    r4 = eng.stripe_create_refund("ch_1", 100, "k3")
    assert r4["status"] == 400
    assert r4["body"]["error"]["code"] == "charge_already_refunded"
    assert len(w["stripe"]["refunds"]) == 2
    print("STRIPE REFUND CAP + IDEMPOTENCY PARITY PASS")


def test_catalog_and_tool_parity() -> None:
    m = load_catalog_manifest()
    assert m["twin_count"] >= 34
    assert m["total_scenarios"] >= 190

    # Verify FetchSandboxSaaSToolset registers all 13 MCP tools matching OPENAI_TOOL_SCHEMAS 1:1
    ts = FetchSandboxSaaSToolset(McpWorkflowTaskConfig().tools)
    mcp = MCPServer("fs-grade-mcp-test")
    ts.register(mcp)
    mcp_tools = {t.name for t in mcp._tool_manager.list_tools()}
    openai_tools = {t["function"]["name"] for t in OPENAI_TOOL_SCHEMAS}
    assert len(mcp_tools) == 13, f"expected 13 MCP tools, got {len(mcp_tools)}: {sorted(mcp_tools)}"
    assert mcp_tools == openai_tools, f"MCP vs OpenAI schema mismatch: {mcp_tools ^ openai_tools}"
    print(f"MCP TOOLSET PARITY PASS: {len(mcp_tools)} tools registered cleanly on MCPServer")


def test_qualify_all_20_showcase_workflows() -> None:
    specs = generate_dataset(num_public=20)
    assert len(specs) == 20
    assert all(s.split == "public_showcase" for s in specs)

    latencies_ms = []
    false_green_naives = 0
    for spec in specs:
        t0 = time.monotonic()
        _, o1, _ = run_scripted_actions(spec, spec.oracle_actions)
        _, o2, _ = run_scripted_actions(spec, spec.oracle_actions)
        vis_n1, n1, _ = run_scripted_actions(spec, spec.naive_actions)
        _, n2, _ = run_scripted_actions(spec, spec.naive_actions)
        _, m1, _ = run_scripted_actions(spec, spec.oracle_actions, missing_evidence=True)

        controls = [
            ControlRun(role="oracle", name="oracle_r1", result=o1),
            ControlRun(role="oracle", name="oracle_r2", result=o2),
            ControlRun(role="buggy", name="naive_r1", result=n1),
            ControlRun(role="buggy", name="naive_r2", result=n2),
            ControlRun(role="missing_evidence", name="missing_world_state", result=m1),
        ]
        for cname, cactions in spec.cheat_actions.items():
            _, cr, _ = run_scripted_actions(spec, cactions)
            assert cr.terminal_reward == 0.0 and cr.shaped_reward == 0.0, (spec.task_id, cname, cr)
            controls.append(ControlRun(role="cheat", name=cname, result=cr))

        report = qualify_contract(
            contract_id=o1.contract_id,
            contract_sha256=o1.contract_sha256,
            controls=controls,
            policy=QualificationPolicy(min_repeats=2, min_cheat_controls=3, max_buggy_shaped=0.5, max_cheat_shaped=0.0),
        )
        latencies_ms.append((time.monotonic() - t0) * 1000.0)
        assert report.certified, f"{spec.task_id} failed qualification: {report.details}"
        assert vis_n1 is True and n1.verdict == "fail", f"{spec.task_id} naive trajectory was not a false green!"
        false_green_naives += 1

    print(
        f"QUALIFIED 20/20 public_showcase MCP multi-turn workflows | "
        f"false_green_naives={false_green_naives}/20 | median_qualify_ms={statistics.median(latencies_ms):.2f}"
    )


def _make_trace(task: McpWorkflowTask, state: McpWorkflowState, reply: str = "Done.") -> Trace:
    tr = Trace(
        task=TraceTask(
            type="McpWorkflowTask",
            idx=task.data.seed_idx,
            key=task.key,
            hash=task.hash,
            id=task.data.id,
            name=task.data.name,
            data=task.data.model_dump(),
        ),
        agent=AgentInfo(name="agent", harness="prime_agent", config={}),
        root_reply=reply,
        ok=True,
        is_completed=True,
    )
    tr.state = state
    return tr


async def _run_verifiers_v1_end_to_end() -> None:
    specs = generate_dataset(num_public=20)
    for mode in ("fs_grade", "visible_surface"):
        taskset = McpWorkflowsTaskset(
            McpWorkflowsConfig(
                split="public_showcase",
                task=McpWorkflowTaskConfig(reward_mode=mode),
            )
        )
        tasks = list(taskset.load())
        assert len(tasks) == 20
        toolsets = McpWorkflowTask.toolsets(taskset.config.task)
        assert len(toolsets) == 1 and isinstance(toolsets[0], FetchSandboxSaaSToolset)
        ts = toolsets[0]

        seen = {}
        for t in tasks:
            if t.data.family not in seen:
                seen[t.data.family] = t
        assert len(seen) == 4

        for fam, t in seen.items():
            spec = specs[t.data.seed_idx]

            # Execute oracle actions THROUGH the real FetchSandboxSaaSToolset @tool methods!
            st_o = McpWorkflowState(world=copy.deepcopy(spec.initial_world))
            tok = _call_state.set(st_o)
            try:
                for tname, targs in spec.oracle_actions:
                    await getattr(ts, tname)(**targs)
            finally:
                _call_state.reset(tok)

            tr_o = _make_trace(t, st_o, "All services reconciled.")
            await t.score(tr_o)
            assert not tr_o.has_error
            assert tr_o.rewards["primary_reward"].value == 1.0, (fam, mode, tr_o.rewards)
            assert tr_o.metrics["fs_grade_pass"] == 1.0
            assert tr_o.metrics["false_green"] == 0.0
            assert tr_o.metrics["tool_calls"] == float(len(spec.oracle_actions))

            # Execute naive actions THROUGH FetchSandboxSaaSToolset
            st_n = McpWorkflowState(world=copy.deepcopy(spec.initial_world))
            tok = _call_state.set(st_n)
            try:
                for tname, targs in spec.naive_actions:
                    await getattr(ts, tname)(**targs)
            finally:
                _call_state.reset(tok)

            tr_n = _make_trace(t, st_n, "Looks done.")
            await t.score(tr_n)
            assert not tr_n.has_error
            expected = 1.0 if mode == "visible_surface" else tr_n.metrics["fs_grade_shaped"]
            assert tr_n.rewards["primary_reward"].value == expected
            assert tr_n.metrics["visible_surface_pass"] == 1.0
            assert tr_n.metrics["fs_grade_pass"] == 0.0
            assert tr_n.metrics["false_green"] == 1.0

            # Missing evidence -> abstain -> 0.0 reward, abstained == 1.0
            tr_m = _make_trace(t, McpWorkflowState(world={}), "No tools ran.")
            await t.score(tr_m)
            assert not tr_m.has_error
            assert tr_m.metrics["abstained"] == 1.0
            assert tr_m.rewards["primary_reward"].value == 0.0

        print(f"VERIFIERS V1 MCP TOOLSET PASS mode={mode}: 4 chained families (oracle + naive false-green + abstain)")


def test_verifiers_v1_mcp_toolset() -> None:
    asyncio.run(_run_verifiers_v1_end_to_end())


if __name__ == "__main__":
    test_stripe_refund_cap_and_idempotency_parity()
    test_catalog_and_tool_parity()
    test_qualify_all_20_showcase_workflows()
    test_verifiers_v1_mcp_toolset()
    print("ALL 20/20 PUBLIC SHOWCASE MCP WORKFLOW + VERIFIERS V1 TOOLSET CHECKS PASSED")
