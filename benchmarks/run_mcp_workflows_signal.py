"""Phase 4a: Multi-turn cross-service SaaS MCP tool-calling k=4 RL signal proof.

Runs an open-weight model (`qwen/qwen3.5-9b` by default) in a real multi-turn
function-calling loop (up to 18 turns per episode) against `fs_grade_mcp_workflows`'s
13 stateful FetchSandbox SaaS tools, grades the final cross-service state graph with
0 verifier LLM tokens via `fs_grade.kernel.grade`, and saves full trajectories for
manual audit.
"""
from __future__ import annotations

import asyncio
from collections import defaultdict
import copy
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import statistics
import sys
import time
from typing import Any
import urllib.error
import urllib.request

REPO_ROOT = Path(__file__).resolve().parents[1]
PKG_ROOT = REPO_ROOT / "environments" / "fs_grade_mcp_workflows"
if str(PKG_ROOT) not in sys.path:
    sys.path.insert(0, str(PKG_ROOT))

from fs_grade_mcp_workflows.env import SYSTEM_PROMPT  # noqa: E402
from fs_grade_mcp_workflows.workflows import McpWorkflowSpec, evaluate_world, generate_dataset  # noqa: E402
from fs_grade_mcp_workflows.world import OPENAI_TOOL_SCHEMAS, WorldEngine, load_catalog_manifest  # noqa: E402

MODEL = os.environ.get("FS_MCP_MODEL", "qwen/qwen3.5-9b")
API_BASE = os.environ.get("PRIME_INFERENCE_BASE", "https://api.pinference.ai/api/v1")
K_ROLLOUTS = int(os.environ.get("FS_MCP_K", "4"))
NUM_TASKS = int(os.environ.get("FS_MCP_NUM_TASKS", "8"))  # idx 0..7 (2 per family from public_showcase)
MAX_TURNS = int(os.environ.get("FS_MCP_MAX_TURNS", "18"))
TEMPERATURE = float(os.environ.get("FS_MCP_TEMP", "0.7"))
MAX_TOKENS_PER_TURN = int(os.environ.get("FS_MCP_MAX_TOKENS", "1024"))
CONCURRENCY = int(os.environ.get("FS_MCP_CONCURRENCY", "6"))
OUT_DIR = Path(
    os.environ.get(
        "FS_MCP_OUT_DIR",
        str(REPO_ROOT / "benchmarks" / "results" / "2026-12-19-mcp-workflows-rl-signal"),
    )
)

PRICING_USD_PER_MTOK = {
    "qwen/qwen3.5-9b": (0.085, 0.125),
    "qwen/qwen4-35b-a3b": (0.06, 0.36),
}


def pass_at_k(n: int, c: int, k: int) -> float:
    if n < k:
        return 0.0
    if n - c < k:
        return 1.0
    return 1.0 - (math.comb(n - c, k) / math.comb(n, k))


def _call_chat_sync(messages: list[dict[str, Any]], api_key: str, team_id: str) -> dict[str, Any]:
    body = json.dumps(
        {
            "model": MODEL,
            "messages": messages,
            "tools": OPENAI_TOOL_SCHEMAS,
            "tool_choice": "auto",
            "temperature": TEMPERATURE,
            "max_tokens": MAX_TOKENS_PER_TURN,
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        f"{API_BASE}/chat/completions",
        data=body,
        headers={
            "Authorization": f"Bearer {api_key}",
            "X-Prime-Team-ID": team_id,
            "Content-Type": "application/json",
        },
        method="POST",
    )
    last_err: Exception | None = None
    for attempt in range(4):
        try:
            with urllib.request.urlopen(req, timeout=180) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError) as exc:
            last_err = exc
            time.sleep(1.5 * (attempt + 1))
    raise RuntimeError(f"Prime Inference call failed: {last_err}")


def _run_episode_sync(spec: McpWorkflowSpec, rollout_idx: int, api_key: str, team_id: str) -> dict[str, Any]:
    world = copy.deepcopy(spec.initial_world)
    engine = WorldEngine(world)
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": spec.prompt},
    ]
    t0 = time.monotonic()
    turns = 0
    total_prompt_tokens = 0
    total_comp_tokens = 0
    reported_cost_sum = 0.0
    all_had_reported_cost = True
    final_reply = ""
    stop_reason = "max_turns"
    parse_errors = 0

    for turn in range(MAX_TURNS):
        turns += 1
        raw = _call_chat_sync(messages, api_key, team_id)
        usage = raw.get("usage") or {}
        total_prompt_tokens += int(usage.get("prompt_tokens") or 0)
        total_comp_tokens += int(usage.get("completion_tokens") or 0)
        if usage.get("cost") is not None:
            reported_cost_sum += float(usage["cost"])
        else:
            all_had_reported_cost = False

        choice = (raw.get("choices") or [{}])[0]
        msg = choice.get("message") or {}
        content = msg.get("content") or ""
        tool_calls = msg.get("tool_calls") or []

        assistant_entry: dict[str, Any] = {"role": "assistant", "content": content}
        if tool_calls:
            assistant_entry["tool_calls"] = tool_calls
        messages.append(assistant_entry)

        if not tool_calls:
            final_reply = str(content)
            stop_reason = str(choice.get("finish_reason") or "stop")
            break

        for tc in tool_calls:
            tc_id = tc.get("id") or f"call_{turn}"
            fn = tc.get("function") or {}
            fname = str(fn.get("name") or "")
            raw_args = fn.get("arguments") or "{}"
            if isinstance(raw_args, str):
                try:
                    parsed_args = json.loads(raw_args) if raw_args.strip() else {}
                except json.JSONDecodeError:
                    parse_errors += 1
                    parsed_args = None
            elif isinstance(raw_args, dict):
                parsed_args = raw_args
            else:
                parse_errors += 1
                parsed_args = None

            if not isinstance(parsed_args, dict):
                tool_result = {"status": 400, "body": {"error": "Invalid JSON tool arguments"}}
            else:
                tool_result = engine.dispatch(fname, parsed_args)

            messages.append(
                {
                    "role": "tool",
                    "tool_call_id": tc_id,
                    "name": fname,
                    "content": json.dumps(tool_result),
                }
            )

    t_g0 = time.monotonic()
    vis_ok, grade_res = evaluate_world(world, spec, final_reply=final_reply)
    grade_ms = round((time.monotonic() - t_g0) * 1000.0, 3)
    elapsed_ms = round((time.monotonic() - t0) * 1000.0, 1)

    g = grade_res.to_dict()
    verdict = g["verdict"]
    false_green = bool(vis_ok and verdict == "fail")
    failed_checks = [c["id"] for c in g["checks"] if c["status"] != "pass"]
    in_rate, out_rate = PRICING_USD_PER_MTOK.get(MODEL, (0.085, 0.125))
    est_cost = (total_prompt_tokens / 1e6) * in_rate + (total_comp_tokens / 1e6) * out_rate

    return {
        "task_id": spec.task_id,
        "seed_idx": spec.seed_idx,
        "family": spec.family,
        "services": list(spec.services),
        "split": spec.split,
        "rollout_idx": rollout_idx,
        "turns": turns,
        "tool_calls": len(world["tool_log"]),
        "stop_reason": stop_reason,
        "arg_parse_errors": parse_errors,
        "elapsed_ms": elapsed_ms,
        "grade_ms": grade_ms,
        "prompt_tokens": total_prompt_tokens,
        "completion_tokens": total_comp_tokens,
        "reported_cost_usd": round(reported_cost_sum, 6) if all_had_reported_cost else None,
        "estimated_cost_usd": round(est_cost, 6),
        "visible_surface_pass": bool(vis_ok),
        "verdict": verdict,
        "terminal_reward": g["terminal_reward"],
        "shaped_reward": g["shaped_reward"],
        "checks_passed": g["counts"]["pass"],
        "checks_total": g["counts"]["total"],
        "failed_checks": failed_checks,
        "false_green": false_green,
        "tool_log": world["tool_log"],
        "final_reply_preview": final_reply[:500],
    }


async def _run_one(sem: asyncio.Semaphore, spec: McpWorkflowSpec, r_idx: int, api_key: str, team_id: str) -> dict[str, Any]:
    async with sem:
        return await asyncio.to_thread(_run_episode_sync, spec, r_idx, api_key, team_id)


async def main() -> None:
    api_key = os.environ["PRIME_API_KEY"]
    team_id = os.environ["PRIME_TEAM_ID"]
    specs = generate_dataset(num_public=20)[:NUM_TASKS]
    assert len(specs) == NUM_TASKS

    print(
        f"Running Phase 4a Multi-Turn MCP Workflows signal proof: model={MODEL}, tasks={len(specs)}, "
        f"k={K_ROLLOUTS} ({len(specs) * K_ROLLOUTS} multi-turn episodes), max_turns={MAX_TURNS}, temp={TEMPERATURE}",
        flush=True,
    )
    sem = asyncio.Semaphore(CONCURRENCY)
    t0 = time.monotonic()
    rows = await asyncio.gather(
        *(_run_one(sem, spec, r_idx, api_key, team_id) for spec in specs for r_idx in range(K_ROLLOUTS))
    )
    elapsed_s = round(time.monotonic() - t0, 2)
    rows.sort(key=lambda r: (r["seed_idx"], r["rollout_idx"]))

    by_task: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_family: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        by_task[r["task_id"]].append(r)
        by_family[r["family"]].append(r)

    per_task = []
    p1s, p2s, p4s = [], [], []
    bin_var = 0
    shaped_var = 0
    sat = 0
    zero_p = 0
    for spec in specs:
        trows = by_task[spec.task_id]
        n = len(trows)
        c = sum(1 for r in trows if r["verdict"] == "pass")
        p1, p2, p4 = pass_at_k(n, c, 1), pass_at_k(n, c, 2), pass_at_k(n, c, 4)
        p1s.append(p1)
        p2s.append(p2)
        p4s.append(p4)
        svals = [float(r["shaped_reward"] or 0.0) for r in trows]
        if 0 < c < n:
            bin_var += 1
        if len(set(round(v, 4) for v in svals)) > 1:
            shaped_var += 1
        if c == n:
            sat += 1
        if c == 0:
            zero_p += 1
        per_task.append(
            {
                "task_id": spec.task_id,
                "family": spec.family,
                "services": list(spec.services),
                "n": n,
                "fs_grade_passes": c,
                "visible_surface_passes": sum(1 for r in trows if r["visible_surface_pass"]),
                "false_greens": sum(1 for r in trows if r["false_green"]),
                "pass_at_1": round(p1, 4),
                "pass_at_2": round(p2, 4),
                "pass_at_4": round(p4, 4),
                "mean_shaped_reward": round(statistics.mean(svals), 4),
                "mean_turns": round(statistics.mean(r["turns"] for r in trows), 2),
                "mean_tool_calls": round(statistics.mean(r["tool_calls"] for r in trows), 2),
                "failed_checks_sample": [r["failed_checks"] for r in trows],
            }
        )

    per_family = {}
    for fam, frows in sorted(by_family.items()):
        ftasks = [t for t in per_task if t["family"] == fam]
        fails = [r for r in frows if r["verdict"] == "fail"]
        fgs = [r for r in frows if r["false_green"]]
        per_family[fam] = {
            "tasks": len(ftasks),
            "episodes": len(frows),
            "pass_at_1": round(statistics.mean(t["pass_at_1"] for t in ftasks), 4),
            "pass_at_4": round(statistics.mean(t["pass_at_4"] for t in ftasks), 4),
            "mean_shaped_reward": round(statistics.mean(float(r["shaped_reward"] or 0.0) for r in frows), 4),
            "mean_turns": round(statistics.mean(r["turns"] for r in frows), 2),
            "mean_tool_calls": round(statistics.mean(r["tool_calls"] for r in frows), 2),
            "visible_surface_pass_rate": round(sum(1 for r in frows if r["visible_surface_pass"]) / len(frows), 4),
            "failing_episodes": len(fails),
            "false_greens": len(fgs),
            "false_green_rate_among_failures": round(len(fgs) / len(fails), 4) if fails else 0.0,
        }

    total = len(rows)
    passes = sum(1 for r in rows if r["verdict"] == "pass")
    fails = sum(1 for r in rows if r["verdict"] == "fail")
    abstains = sum(1 for r in rows if r["verdict"] == "abstain")
    vis_cnt = sum(1 for r in rows if r["visible_surface_pass"])
    fg_cnt = sum(1 for r in rows if r["false_green"])
    rep_costs = [r["reported_cost_usd"] for r in rows if r["reported_cost_usd"] is not None]
    total_cost = round(sum(rep_costs), 6) if len(rep_costs) == len(rows) else round(sum(r["estimated_cost_usd"] for r in rows), 6)
    catalog = load_catalog_manifest()

    summary = {
        "benchmark": "phase4a_fs_grade_mcp_workflows_multiturn_k4_rl_signal",
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "environment": {
            "name": "fs_grade_mcp_workflows",
            "version": "0.1.0",
            "mode": "multi_turn_mcp_toolset",
            "catalog_twins_total": catalog["twin_count"],
            "catalog_scenarios_total": catalog["total_scenarios"],
            "mcp_tool_count": len(OPENAI_TOOL_SCHEMAS),
            "total_dataset_tasks": 20,
            "public_showcase_split": 20,
            "evaluated_tasks": len(specs),
            "verifier_llm_tokens": 0,
        },
        "model": {
            "id": MODEL,
            "api_base": API_BASE,
            "temperature": TEMPERATURE,
            "max_turns": MAX_TURNS,
            "max_tokens_per_turn": MAX_TOKENS_PER_TURN,
            "k_rollouts_per_task": K_ROLLOUTS,
        },
        "aggregate": {
            "total_episodes": total,
            "elapsed_sec": elapsed_s,
            "median_grade_ms": round(statistics.median(r["grade_ms"] for r in rows), 3),
            "mean_turns": round(statistics.mean(r["turns"] for r in rows), 2),
            "mean_tool_calls": round(statistics.mean(r["tool_calls"] for r in rows), 2),
            "pass_at_1": round(statistics.mean(p1s), 4),
            "pass_at_2": round(statistics.mean(p2s), 4),
            "pass_at_4": round(statistics.mean(p4s), 4),
            "pass_at_4_minus_pass_at_1": round(statistics.mean(p4s) - statistics.mean(p1s), 4),
            "mean_shaped_reward": round(statistics.mean(float(r["shaped_reward"] or 0.0) for r in rows), 4),
            "visible_surface_pass_rate": round(vis_cnt / total, 4),
            "fs_grade_passes": passes,
            "fs_grade_fails": fails,
            "fs_grade_abstains": abstains,
            "false_greens": fg_cnt,
            "false_green_rate_among_failures": round(fg_cnt / fails, 4) if fails else 0.0,
            "tasks_with_binary_grpo_variance": bin_var,
            "tasks_with_shaped_grpo_variance": shaped_var,
            "tasks_saturated_all_k_pass": sat,
            "tasks_zero_pass": zero_p,
            "total_arg_parse_errors": sum(r["arg_parse_errors"] for r in rows),
            "total_prompt_tokens": sum(r["prompt_tokens"] for r in rows),
            "total_completion_tokens": sum(r["completion_tokens"] for r in rows),
            "cost_usd": total_cost,
            "cost_source": "usage.cost" if len(rep_costs) == len(rows) else "models_pricing_estimate",
        },
        "per_family": per_family,
        "per_task": per_task,
    }

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    summary_path = OUT_DIR / "mcp_workflows_k4_rl_signal_summary.json"
    rollouts_path = OUT_DIR / "mcp_workflows_k4_trajectories.jsonl"
    summary_path.write_text(json.dumps(summary, indent=2) + "\n")
    with rollouts_path.open("w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")

    print("\n=== PHASE 4a MULTI-TURN MCP WORKFLOWS RL SIGNAL SUMMARY ===", flush=True)
    print(json.dumps(summary["aggregate"], indent=2), flush=True)
    print("\n=== PER FAMILY ===", flush=True)
    print(json.dumps(per_family, indent=2), flush=True)
    print(f"\nSaved summary: {summary_path}", flush=True)
    print(f"Saved trajectories: {rollouts_path}", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
