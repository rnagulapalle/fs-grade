"""Phase 3a: Open-weight pass@4 RL signal proof on FetchSandbox real-twin `fs_grade_saas_twins`.

Runs `k=4` blind rollouts per unseen held-out task across all 5 FetchSandbox SaaS twin
providers (Stripe, Paddle, Slack, HubSpot, Resend) on Prime Inference, grades every
rollout with 0 verifier LLM tokens through `evaluate_code_isolated`, and writes a
canonical receipt + full rollout log for manual audit.
"""
from __future__ import annotations

import asyncio
from collections import defaultdict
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
PKG_ROOT = REPO_ROOT / "environments" / "fs_grade_saas_twins"
if str(PKG_ROOT) not in sys.path:
    sys.path.insert(0, str(PKG_ROOT))

from fs_grade_saas_twins.env import SYSTEM_PROMPT  # noqa: E402
from fs_grade_saas_twins.evaluator import evaluate_code_isolated, extract_python_code  # noqa: E402
from fs_grade_saas_twins.families import SaasTwinTaskSpec, generate_dataset  # noqa: E402
from fs_grade_saas_twins.twins import load_catalog_manifest  # noqa: E402

MODEL = os.environ.get("FS_SAAS_MODEL", "qwen/qwen3.5-9b")
API_BASE = os.environ.get("PRIME_INFERENCE_BASE", "https://api.pinference.ai/api/v1")
K_ROLLOUTS = int(os.environ.get("FS_SAAS_K", "4"))
NUM_TASKS = int(os.environ.get("FS_SAAS_NUM_TASKS", "10"))  # idx 80..89 (2 per provider)
TEMPERATURE = float(os.environ.get("FS_SAAS_TEMP", "0.7"))
MAX_TOKENS = int(os.environ.get("FS_SAAS_MAX_TOKENS", "4096"))
CONCURRENCY = int(os.environ.get("FS_SAAS_CONCURRENCY", "8"))
OUT_DIR = Path(os.environ.get("FS_SAAS_OUT_DIR", str(REPO_ROOT / "results" / "2026-12-19-saas-twins-rl-signal")))

# Verified from /v1/models on 2026-12-19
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


def _call_chat_sync(prompt: str, api_key: str, team_id: str) -> dict[str, Any]:
    body = json.dumps(
        {
            "model": MODEL,
            "messages": [
                {"role": "system", "content": SYSTEM_PROMPT},
                {"role": "user", "content": prompt},
            ],
            "temperature": TEMPERATURE,
            "max_tokens": MAX_TOKENS,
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
            t0 = time.monotonic()
            with urllib.request.urlopen(req, timeout=180) as resp:
                raw = json.loads(resp.read().decode("utf-8"))
            raw["_latency_ms"] = round((time.monotonic() - t0) * 1000.0, 1)
            return raw
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError) as exc:
            last_err = exc
            time.sleep(1.5 * (attempt + 1))
    raise RuntimeError(f"Prime Inference call failed after retries: {last_err}")


async def _run_one(
    sem: asyncio.Semaphore,
    spec: SaasTwinTaskSpec,
    rollout_idx: int,
    api_key: str,
    team_id: str,
) -> dict[str, Any]:
    async with sem:
        raw = await asyncio.to_thread(_call_chat_sync, spec.prompt, api_key, team_id)
    choice = (raw.get("choices") or [{}])[0]
    msg = choice.get("message") or {}
    reply = str(msg.get("content") or "")
    finish_reason = choice.get("finish_reason")
    usage = raw.get("usage") or {}
    code = extract_python_code(reply)
    t_g0 = time.monotonic()
    graded = await asyncio.to_thread(evaluate_code_isolated, code, spec, timeout_sec=10.0)
    grade_ms = round((time.monotonic() - t_g0) * 1000.0, 2)
    g = graded["grade"]
    vis = bool(graded["visible_smoke_pass"])
    verdict = g["verdict"]
    false_green = bool(vis and verdict == "fail")
    failed_checks = [c["id"] for c in g["checks"] if c["status"] != "pass"]
    prompt_toks = int(usage.get("prompt_tokens") or 0)
    comp_toks = int(usage.get("completion_tokens") or 0)
    in_rate, out_rate = PRICING_USD_PER_MTOK.get(MODEL, (0.085, 0.125))
    est_cost = (prompt_toks / 1_000_000.0) * in_rate + (comp_toks / 1_000_000.0) * out_rate
    reported_cost = usage.get("cost")
    return {
        "task_id": spec.task_id,
        "seed_idx": spec.seed_idx,
        "provider": spec.provider,
        "family": spec.family,
        "split": spec.split,
        "rollout_idx": rollout_idx,
        "finish_reason": finish_reason,
        "inference_ms": raw.get("_latency_ms"),
        "grade_ms": grade_ms,
        "prompt_tokens": prompt_toks,
        "completion_tokens": comp_toks,
        "reported_cost_usd": float(reported_cost) if reported_cost is not None else None,
        "estimated_cost_usd": round(est_cost, 6),
        "visible_smoke_pass": vis,
        "verdict": verdict,
        "terminal_reward": g["terminal_reward"],
        "shaped_reward": g["shaped_reward"],
        "checks_passed": g["counts"]["pass"],
        "checks_total": g["counts"]["total"],
        "failed_checks": failed_checks,
        "false_green": false_green,
        "exec_error": graded["exec_error"],
        "code_len": len(code),
        "extracted_code": code,
        "reply_preview": reply[:600],
    }


async def main() -> None:
    api_key = os.environ["PRIME_API_KEY"]
    team_id = os.environ["PRIME_TEAM_ID"]
    all_specs = generate_dataset(num_train=80, num_eval=20)
    eval_specs = [s for s in all_specs if s.split == "eval"][:NUM_TASKS]
    assert len(eval_specs) == NUM_TASKS

    print(
        f"Running Phase 3a SaaS-twins signal proof: model={MODEL}, tasks={len(eval_specs)} unseen eval, "
        f"k={K_ROLLOUTS} ({len(eval_specs) * K_ROLLOUTS} rollouts), temp={TEMPERATURE}, max_tokens={MAX_TOKENS}",
        flush=True,
    )
    sem = asyncio.Semaphore(CONCURRENCY)
    t0 = time.monotonic()
    jobs = [
        _run_one(sem, spec, r_idx, api_key, team_id)
        for spec in eval_specs
        for r_idx in range(K_ROLLOUTS)
    ]
    rows = await asyncio.gather(*jobs)
    elapsed_s = round(time.monotonic() - t0, 2)

    rows.sort(key=lambda r: (r["seed_idx"], r["rollout_idx"]))
    by_task: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_provider: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        by_task[r["task_id"]].append(r)
        by_provider[r["provider"]].append(r)

    per_task = []
    p1_list, p2_list, p4_list = [], [], []
    tasks_with_binary_variance = 0
    tasks_with_shaped_variance = 0
    tasks_saturated = 0
    tasks_zero_pass = 0
    for spec in eval_specs:
        trows = by_task[spec.task_id]
        n = len(trows)
        c = sum(1 for r in trows if r["verdict"] == "pass")
        vis_c = sum(1 for r in trows if r["visible_smoke_pass"])
        fg_c = sum(1 for r in trows if r["false_green"])
        p1 = pass_at_k(n, c, 1)
        p2 = pass_at_k(n, c, 2)
        p4 = pass_at_k(n, c, 4)
        p1_list.append(p1)
        p2_list.append(p2)
        p4_list.append(p4)
        shaped_vals = [float(r["shaped_reward"] or 0.0) for r in trows]
        if 0 < c < n:
            tasks_with_binary_variance += 1
        if len(set(round(v, 4) for v in shaped_vals)) > 1:
            tasks_with_shaped_variance += 1
        if c == n:
            tasks_saturated += 1
        if c == 0:
            tasks_zero_pass += 1
        per_task.append(
            {
                "task_id": spec.task_id,
                "provider": spec.provider,
                "family": spec.family,
                "n": n,
                "fs_grade_passes": c,
                "visible_smoke_passes": vis_c,
                "false_greens": fg_c,
                "pass_at_1": round(p1, 4),
                "pass_at_2": round(p2, 4),
                "pass_at_4": round(p4, 4),
                "mean_shaped_reward": round(statistics.mean(shaped_vals), 4),
                "shaped_rewards": [round(v, 4) for v in shaped_vals],
                "failed_checks_sample": [r["failed_checks"] for r in trows],
            }
        )

    per_provider = {}
    for prov, prows in sorted(by_provider.items()):
        ptasks = [t for t in per_task if t["provider"] == prov]
        fails = [r for r in prows if r["verdict"] == "fail"]
        fgs = [r for r in prows if r["false_green"]]
        per_provider[prov] = {
            "tasks": len(ptasks),
            "rollouts": len(prows),
            "pass_at_1": round(statistics.mean(t["pass_at_1"] for t in ptasks), 4),
            "pass_at_4": round(statistics.mean(t["pass_at_4"] for t in ptasks), 4),
            "mean_shaped_reward": round(statistics.mean(float(r["shaped_reward"] or 0.0) for r in prows), 4),
            "visible_smoke_pass_rate": round(sum(1 for r in prows if r["visible_smoke_pass"]) / len(prows), 4),
            "failing_rollouts": len(fails),
            "false_greens": len(fgs),
            "false_green_rate_among_failures": round(len(fgs) / len(fails), 4) if fails else 0.0,
        }

    total_rollouts = len(rows)
    total_passes = sum(1 for r in rows if r["verdict"] == "pass")
    total_fails = sum(1 for r in rows if r["verdict"] == "fail")
    total_abstains = sum(1 for r in rows if r["verdict"] == "abstain")
    total_vis = sum(1 for r in rows if r["visible_smoke_pass"])
    total_fg = sum(1 for r in rows if r["false_green"])
    total_prompt_tokens = sum(r["prompt_tokens"] for r in rows)
    total_comp_tokens = sum(r["completion_tokens"] for r in rows)
    reported_costs = [r["reported_cost_usd"] for r in rows if r["reported_cost_usd"] is not None]
    total_cost = round(sum(reported_costs), 6) if len(reported_costs) == len(rows) else round(sum(r["estimated_cost_usd"] for r in rows), 6)
    catalog = load_catalog_manifest()

    summary = {
        "benchmark": "phase3a_fs_grade_saas_twins_k4_rl_signal",
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "environment": {
            "name": "fs_grade_saas_twins",
            "version": "0.1.0",
            "catalog_twins_total": catalog["twin_count"],
            "catalog_scenarios_total": catalog["total_scenarios"],
            "benchmark_providers": sorted(by_provider.keys()),
            "total_dataset_tasks": 100,
            "train_split": 80,
            "eval_split": 20,
            "evaluated_unseen_tasks": len(eval_specs),
            "verifier_llm_tokens": 0,
        },
        "model": {
            "id": MODEL,
            "api_base": API_BASE,
            "temperature": TEMPERATURE,
            "max_tokens": MAX_TOKENS,
            "k_rollouts_per_task": K_ROLLOUTS,
        },
        "aggregate": {
            "total_rollouts": total_rollouts,
            "elapsed_sec": elapsed_s,
            "median_grade_ms": round(statistics.median(r["grade_ms"] for r in rows), 2),
            "pass_at_1": round(statistics.mean(p1_list), 4),
            "pass_at_2": round(statistics.mean(p2_list), 4),
            "pass_at_4": round(statistics.mean(p4_list), 4),
            "pass_at_4_minus_pass_at_1": round(statistics.mean(p4_list) - statistics.mean(p1_list), 4),
            "mean_shaped_reward": round(statistics.mean(float(r["shaped_reward"] or 0.0) for r in rows), 4),
            "visible_smoke_pass_rate": round(total_vis / total_rollouts, 4),
            "fs_grade_passes": total_passes,
            "fs_grade_fails": total_fails,
            "fs_grade_abstains": total_abstains,
            "false_greens": total_fg,
            "false_green_rate_among_failures": round(total_fg / total_fails, 4) if total_fails else 0.0,
            "tasks_with_binary_grpo_variance": tasks_with_binary_variance,
            "tasks_with_shaped_grpo_variance": tasks_with_shaped_variance,
            "tasks_saturated_all_k_pass": tasks_saturated,
            "tasks_zero_pass": tasks_zero_pass,
            "timeout_or_parse_errors": sum(1 for r in rows if (r["exec_error"] or "").startswith("timeout_or_parse")),
            "total_prompt_tokens": total_prompt_tokens,
            "total_completion_tokens": total_comp_tokens,
            "cost_usd": total_cost,
            "cost_source": "usage.cost" if len(reported_costs) == len(rows) else "models_pricing_estimate",
        },
        "per_provider": per_provider,
        "per_task": per_task,
    }

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    summary_path = OUT_DIR / "saas_twins_k4_rl_signal_summary.json"
    rollouts_path = OUT_DIR / "saas_twins_k4_rollouts.jsonl"
    summary_path.write_text(json.dumps(summary, indent=2) + "\n")
    with rollouts_path.open("w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")

    print("\n=== PHASE 3a SAAS-TWINS RL SIGNAL SUMMARY ===", flush=True)
    print(json.dumps(summary["aggregate"], indent=2), flush=True)
    print("\n=== PER PROVIDER ===", flush=True)
    print(json.dumps(per_provider, indent=2), flush=True)
    print(f"\nSaved summary: {summary_path}", flush=True)
    print(f"Saved rollouts: {rollouts_path}", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
