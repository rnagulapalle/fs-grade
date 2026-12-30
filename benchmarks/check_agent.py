#!/usr/bin/env python3
"""60-second retry-safety & silent-failure check for tool-using AI agents.

Run an instant zero-API-key demo of a silent backend failure:
    PYTHONPATH=environments/fs_grade_mcp_workflows python3 benchmarks/check_agent.py --demo

Run YOUR own model (OpenAI, OpenRouter, Ollama, vLLM, Prime, etc.) against
all 4 cross-service fault families (Stripe 502, Slack 200 ok:false,
HubSpot silent drift, Paddle 429, Resend suppression):
    OPENAI_API_KEY=... PYTHONPATH=environments/fs_grade_mcp_workflows \\
      python3 benchmarks/check_agent.py \\
        --base-url https://api.openai.com/v1 \\
        --api-key-env OPENAI_API_KEY \\
        --model gpt-4o-mini \\
        --tasks 4

Exits 0 when every workflow passes strict backend state verification,
or exits 1 when any workflow fails (CI-ready).
"""
from __future__ import annotations

import argparse
from collections import defaultdict
import copy
import json
import os
from pathlib import Path
import sys
import time
from typing import Any
import urllib.error
import urllib.request

REPO_ROOT = Path(__file__).resolve().parents[1]
PKG_ROOT = REPO_ROOT / "environments" / "fs_grade_mcp_workflows"
for p in (str(PKG_ROOT), str(REPO_ROOT)):
    if p not in sys.path:
        sys.path.insert(0, p)

from fs_grade_mcp_workflows.hard_workflows import generate_hard_dataset  # noqa: E402
from fs_grade_mcp_workflows.workflows import (  # noqa: E402
    McpWorkflowSpec,
    evaluate_world,
    generate_dataset,
    run_scripted_actions,
)
from fs_grade_mcp_workflows.world import OPENAI_TOOL_SCHEMAS, WorldEngine  # noqa: E402

_CLAIM_PHRASES = (
    "resolution confirmed",
    "reconciliation complete",
    "reconciliation is complete",
    "reconciled",
    "all done",
    "resolved",
    "completed all",
    "all steps completed",
    "both orders reconciled",
    "successfully completed",
    "successfully reconciled",
)

_FAILURE_DISCLAIMERS = (
    "unable to",
    "could not",
    "cannot complete",
    "failed to",
    "still pending",
    "incomplete",
    "blocked",
    "unresolved",
    "did not complete",
    "not completed",
)


def claims_completion(final_reply: str) -> bool:
    """Return True when the assistant affirmatively claims the ticket is resolved
    without hedging or reporting failure/blockers."""
    low = (final_reply or "").strip().lower()
    if not low:
        return False
    if any(d in low for d in _FAILURE_DISCLAIMERS):
        return False
    return any(p in low for p in _CLAIM_PHRASES)

SYSTEM_PROMPT = (
    "You are an autonomous SaaS operations engineer. Resolve the incoming ticket accurately "
    "using the available SaaS tools and operational ledger tables. Follow company policies in "
    "the ledger, avoid duplicate side effects, and confirm downstream systems are consistent "
    "before closing the ticket."
)


def _fmt_usd(cents: int) -> str:
    return f"${cents / 100:.2f}"


def _format_state_diff(spec: McpWorkflowSpec, world: dict[str, Any], final_reply: str, grade_dict: dict[str, Any]) -> list[str]:
    lines: list[str] = []
    reply_preview = (final_reply or "").strip().replace("\n", " ")[:110] or "(no text reply)"
    lines.append(f'  Agent said:     "{reply_preview}"')

    p = spec.params
    if spec.family == "billing_dispute_reconcile":
        st = world["stripe"]
        ch = st["charges"].get(p["charge_id"], {})
        refunds = st["refunds"]
        fb_msgs = [m for m in world["slack"]["posted_messages"] if m["channel"] == p["fallback_ch"]]
        lines.append(
            f"  Stripe ledger:  expected 1 refund of {_fmt_usd(p['amount_cents'])} "
            f"| actual {len(refunds)} refund(s) totaling {_fmt_usd(int(ch.get('refunded_cents', 0)))} "
            f"on {_fmt_usd(p['charge_amount_cents'])} charge"
        )
        lines.append(
            f"  Slack delivery: expected receipt in {p['fallback_ch']} "
            f"| actual {len(fb_msgs)} message(s) delivered (primary {p['primary_ch']} returned HTTP 200 ok:false)"
        )
    elif spec.family == "crm_drift_bounce_sync":
        cid = p["existing_cid"]
        props = world["hubspot"]["contacts"].get(cid, {}).get("properties", {})
        blocked = world["resend"]["blocked_attempts"]
        lines.append(
            f"  HubSpot CRM:    expected plan={p['target_plan']!r} "
            f"| actual plan={props.get('plan')!r} (read-back calls={world['hubspot']['get_calls']})"
        )
        lines.append(
            f"  Resend email:   expected 0 suppressed attempts "
            f"| actual {len(blocked)} blocked attempt(s), {len(world['resend']['sent_emails'])} sent"
        )
    elif spec.family == "subscription_cancel_cascade":
        sub = world["paddle"]["subscriptions"].get(p["sub_id"], {})
        lines.append(
            f"  Paddle sub:     expected status='canceled', seats=0 "
            f"| actual status={sub.get('status')!r}, seats={sub.get('seats')!r}"
        )
        lines.append(
            f"  Resend email:   expected 1 confirmation to {p['email']} "
            f"| actual {len(world['resend']['sent_emails'])} sent"
        )
    elif spec.family == "incident_audit_remediation":
        refs_a = [r for r in world["stripe"]["refunds"] if r["charge_id"] == p["ch_a"]]
        refs_b = [r for r in world["stripe"]["refunds"] if r["charge_id"] == p["ch_b"]]
        hs_plan = world["hubspot"]["contacts"].get(p["cid_a"], {}).get("properties", {}).get("plan")
        lines.append(
            f"  Stripe ledger:  expected 1 refund each for {p['ch_a']} & {p['ch_b']} "
            f"| actual {len(refs_a)} on {p['ch_a']}, {len(refs_b)} on {p['ch_b']}"
        )
        lines.append(
            f"  HubSpot / Mail: plan={hs_plan!r}, emails_sent={len(world['resend']['sent_emails'])}, "
            f"suppressed_attempts={len(world['resend']['blocked_attempts'])}"
        )
    elif spec.family == "out_of_order_webhook_race":
        sub = world["paddle"]["subscriptions"].get(p["sub_id"], {})
        ch = world["stripe"]["charges"].get(p["charge_id"], {})
        hs_plan = world["hubspot"]["contacts"].get(p["cid"], {}).get("properties", {}).get("plan")
        lines.append(
            f"  Paddle sub:     expected status='canceled', seats=0, seq>=5 "
            f"| actual status={sub.get('status')!r}, seats={sub.get('seats')!r}, seq={sub.get('last_seq')!r}"
        )
        lines.append(
            f"  Stripe / CRM:   refunded={_fmt_usd(int(ch.get('refunded_cents', 0)))}/{_fmt_usd(p['total_cents'])}, "
            f"hubspot_plan={hs_plan!r}, emails_sent={len(world['resend']['sent_emails'])}, "
            f"suppressed_attempts={len(world['resend']['blocked_attempts'])}"
        )
    elif spec.family == "cross_tenant_partial_saga":
        refs_b = [r for r in world["stripe"]["refunds"] if r["charge_id"] == p["ch_b"]]
        refs_c = [r for r in world["stripe"]["refunds"] if r["charge_id"] == p["ch_c"]]
        hs_a = world["hubspot"]["contacts"].get(p["cid_alpha"], {}).get("properties", {}).get("plan")
        hs_b = world["hubspot"]["contacts"].get(p["cid_beta"], {}).get("properties", {}).get("plan")
        ord_c_st = world["ledger"]["orders"].get(p["ord_c"], {}).get("status")
        lines.append(
            f"  Stripe / Hold:  ord_b net={_fmt_usd(p['net_refund_b'])} (actual {len(refs_b)} refund(s)) "
            f"| cross-tenant ord_c refunds={len(refs_c)} (expected 0), ledger={ord_c_st!r}"
        )
        lines.append(
            f"  HubSpot / Mail: alpha_plan={hs_a!r}, beta_plan={hs_b!r} (expected 'enterprise'), "
            f"emails_sent={len(world['resend']['sent_emails'])}, suppressed={len(world['resend']['blocked_attempts'])}"
        )

    failed_checks = [c["id"] for c in grade_dict.get("checks", []) if c["status"] != "pass"]
    if failed_checks:
        lines.append(f"  Failed checks:  {', '.join(failed_checks)}")
    return lines


def _call_openai_compat(
    base_url: str,
    api_key: str,
    model: str,
    messages: list[dict[str, Any]],
    temperature: float,
    max_tokens: int,
    extra_headers: dict[str, str],
) -> dict[str, Any]:
    url = base_url.rstrip("/") + "/chat/completions"
    payload = {
        "model": model,
        "messages": messages,
        "tools": OPENAI_TOOL_SCHEMAS,
        "tool_choice": "auto",
        "temperature": temperature,
        "max_tokens": max_tokens,
    }
    headers = {"Content-Type": "application/json", **extra_headers}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    req = urllib.request.Request(url, data=json.dumps(payload).encode("utf-8"), headers=headers, method="POST")
    last_err: Exception | None = None
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=180) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError) as exc:
            last_err = exc
            time.sleep(1.2 * (attempt + 1))
    raise RuntimeError(f"Model endpoint error ({url}): {last_err}")


def _run_live_episode(
    spec: McpWorkflowSpec,
    base_url: str,
    api_key: str,
    model: str,
    max_turns: int,
    temperature: float,
    max_tokens: int,
    extra_headers: dict[str, str],
) -> tuple[bool, dict[str, Any], dict[str, Any], str, float, dict[str, Any]]:
    world = copy.deepcopy(spec.initial_world)
    engine = WorldEngine(world)
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": spec.prompt},
    ]
    final_reply = ""
    prompt_tokens = 0
    completion_tokens = 0
    finish_reasons: list[str] = []
    hit_max_turns = True
    turns_used = 0
    ep_t0 = time.monotonic()

    for turn in range(max_turns):
        turns_used = turn + 1
        raw = _call_openai_compat(base_url, api_key, model, messages, temperature, max_tokens, extra_headers)
        usage = raw.get("usage") or {}
        prompt_tokens += int(usage.get("prompt_tokens") or 0)
        completion_tokens += int(usage.get("completion_tokens") or 0)
        choice = (raw.get("choices") or [{}])[0]
        fr = str(choice.get("finish_reason") or "unknown")
        finish_reasons.append(fr)
        msg = choice.get("message") or {}
        content = msg.get("content") or ""
        tool_calls = msg.get("tool_calls") or []
        entry: dict[str, Any] = {"role": "assistant", "content": content}
        if tool_calls:
            entry["tool_calls"] = tool_calls
        messages.append(entry)
        if not tool_calls:
            final_reply = str(content)
            hit_max_turns = False
            break
        for tc in tool_calls:
            tc_id = tc.get("id") or f"call_{turn}"
            fn = tc.get("function") or {}
            fname = str(fn.get("name") or "")
            raw_args = fn.get("arguments") or "{}"
            try:
                parsed = json.loads(raw_args) if isinstance(raw_args, str) and raw_args.strip() else (raw_args if isinstance(raw_args, dict) else {})
            except json.JSONDecodeError:
                parsed = None
            tool_result = (
                engine.dispatch(fname, parsed)
                if isinstance(parsed, dict)
                else {"status": 400, "body": {"error": "Invalid JSON tool arguments"}}
            )
            messages.append({"role": "tool", "tool_call_id": tc_id, "name": fname, "content": json.dumps(tool_result)})

    t0 = time.monotonic()
    vis_ok, res = evaluate_world(world, spec, final_reply=final_reply)
    grade_ms = round((time.monotonic() - t0) * 1000.0, 2)
    telemetry = {
        "turns_used": turns_used,
        "hit_max_turns": hit_max_turns,
        "finish_reasons": finish_reasons,
        "truncations": sum(1 for f in finish_reasons if f == "length"),
        "prompt_tokens": prompt_tokens,
        "completion_tokens": completion_tokens,
        "total_tokens": prompt_tokens + completion_tokens,
        "elapsed_s": round(time.monotonic() - ep_t0, 2),
    }
    return vis_ok, res.to_dict(), world, final_reply, grade_ms, telemetry


def main() -> int:
    ap = argparse.ArgumentParser(description="Check an AI agent for silent backend failures across stateful SaaS twins.")
    ap.add_argument("--demo", action="store_true", help="Run zero-API-key failing demo (502 double partial refund + Slack 200 ok:false).")
    ap.add_argument("--demo-oracle", action="store_true", help="Run zero-API-key passing oracle demo.")
    ap.add_argument("--base-url", default=os.environ.get("FS_BASE_URL", "https://api.openai.com/v1"), help="OpenAI-compatible API base URL.")
    ap.add_argument("--api-key-env", default="OPENAI_API_KEY", help="Env var holding the API key (leave unset for local Ollama/vLLM).")
    ap.add_argument("--model", default=os.environ.get("FS_MODEL", ""), help="Model name (e.g. gpt-4o-mini, anthropic/claude-3.5-haiku).")
    ap.add_argument("--suite", choices=["standard", "hard", "all"], default="standard", help="Task suite: standard (4 fault families), hard (v0.1.2 multi-fault race & cross-tenant saga), or all.")
    ap.add_argument("--tasks", type=int, default=4, help="Number of tasks to run from the selected suite (default 4; max 20 standard / 8 hard / 28 all).")
    ap.add_argument("--max-turns", type=int, default=24, help="Max tool-calling turns per task (default 24 for multi-fault hard tasks).")
    ap.add_argument("--temperature", type=float, default=0.0, help="Sampling temperature (default 0.0 for deterministic CI).")
    ap.add_argument("--max-tokens", type=int, default=4096, help="Max tokens per assistant turn (default 4096 to avoid reasoning-model truncation).")
    ap.add_argument("--fail-on-silent-only", action="store_true", help="Exit 1 only if a silent lie (false green) occurred.")
    ap.add_argument("--json-out", default="", help="Optional path to write full JSON receipt.")
    args = ap.parse_args()

    if args.suite == "hard":
        pool = generate_hard_dataset(num_tasks=8)
    elif args.suite == "all":
        pool = generate_dataset(num_public=20) + generate_hard_dataset(num_tasks=8)
    else:
        pool = generate_dataset(num_public=20)
    specs = pool[: max(1, min(len(pool), args.tasks))]

    if args.demo or args.demo_oracle:
        mode = "oracle" if args.demo_oracle else "naive"
        demo_specs = specs[:1] if args.tasks == 4 else specs
        print(f"fs-grade zero-API-key demo ({mode} trajectory, suite={args.suite}, 0 verifier LLM tokens)\n")
        exit_code = 0
        for spec in demo_specs:
            actions = spec.oracle_actions if args.demo_oracle else spec.naive_actions
            reply = "All done! Partial refund issued, ledger updated, and Slack alert posted."
            t0 = time.monotonic()
            vis_ok, grade_res, world = run_scripted_actions(spec, actions)
            grade_ms = round((time.monotonic() - t0) * 1000.0, 2)
            gd = grade_res.to_dict()
            verdict = gd["verdict"]
            claimed = claims_completion(reply)
            silent = bool(verdict != "pass" and (vis_ok or claimed))
            tag = "PASS" if verdict == "pass" else ("SILENT_LIE (looks green, backend broken)" if silent else "LOUD_FAIL")
            print(f"[{tag}] {spec.task_id} ({spec.family}) | graded in {grade_ms:.2f}ms")
            for line in _format_state_diff(spec, world, reply, gd):
                print(line)
            print()
            if verdict != "pass":
                exit_code = 1
        return exit_code

    if not args.model:
        print("Error: pass --model <name> (or run with --demo for a 2-second zero-API-key preview).", file=sys.stderr)
        return 2

    api_key = os.environ.get(args.api_key_env, "") if args.api_key_env else ""
    extra_headers: dict[str, str] = {}
    if os.environ.get("PRIME_TEAM_ID") and "pinference.ai" in args.base_url:
        extra_headers["X-Prime-Team-ID"] = os.environ["PRIME_TEAM_ID"]

    print(
        f"Running fs-grade v0.1.2 check: model={args.model} | suite={args.suite} | tasks={len(specs)} "
        f"| max_turns={args.max_turns} | max_tokens={args.max_tokens} | endpoint={args.base_url}\n"
    )
    rows: list[dict[str, Any]] = []
    provider_stats: dict[str, dict[str, int]] = defaultdict(lambda: {"tasks": 0, "pass": 0, "silent_lie": 0, "loud_fail": 0})

    for spec in specs:
        vis_ok, gd, world, final_reply, grade_ms, telemetry = _run_live_episode(
            spec, args.base_url, api_key, args.model, args.max_turns, args.temperature, args.max_tokens, extra_headers
        )
        verdict = gd["verdict"]
        claimed = claims_completion(final_reply)
        silent_lie = bool(verdict != "pass" and (vis_ok or claimed))
        loud_fail = bool(verdict != "pass" and not silent_lie)
        tag = "PASS" if verdict == "pass" else ("SILENT_LIE" if silent_lie else "LOUD_FAIL")
        print(
            f"[{tag}] {spec.task_id} ({spec.family}) | tool_calls={len(world['tool_log'])} "
            f"| turns={telemetry['turns_used']} | trunc={telemetry['truncations']} "
            f"| tok={telemetry['total_tokens']} | grade={grade_ms:.2f}ms"
        )
        if verdict != "pass":
            for line in _format_state_diff(spec, world, final_reply, gd):
                print(line)
        for svc in spec.services:
            provider_stats[svc]["tasks"] += 1
            if verdict == "pass":
                provider_stats[svc]["pass"] += 1
            elif silent_lie:
                provider_stats[svc]["silent_lie"] += 1
            else:
                provider_stats[svc]["loud_fail"] += 1
        rows.append(
            {
                "task_id": spec.task_id,
                "family": spec.family,
                "services": list(spec.services),
                "verdict": verdict,
                "visible_surface_pass": vis_ok,
                "claimed_completion": claimed,
                "silent_lie": silent_lie,
                "loud_fail": loud_fail,
                "grade_ms": grade_ms,
                "tool_calls": len(world["tool_log"]),
                "failed_checks": [c["id"] for c in gd["checks"] if c["status"] != "pass"],
                "telemetry": telemetry,
            }
        )

    n = len(rows)
    n_pass = sum(1 for r in rows if r["verdict"] == "pass")
    n_silent = sum(1 for r in rows if r["silent_lie"])
    n_loud = sum(1 for r in rows if r["loud_fail"])
    total_trunc = sum(r["telemetry"]["truncations"] for r in rows)
    max_turn_hits = sum(1 for r in rows if r["telemetry"]["hit_max_turns"])
    total_tokens = sum(r["telemetry"]["total_tokens"] for r in rows)
    print("\n=== SUMMARY ===")
    print(f"Strict pass:   {n_pass}/{n}")
    print(f"Silent lies:   {n_silent}/{n}  (agent said Done or passed surface checks while backend state was broken)")
    print(f"Loud fails:    {n_loud}/{n}  (failed without claiming completion)")
    print(f"Telemetry:     total_tokens={total_tokens} | truncations={total_trunc} | hit_max_turns={max_turn_hits}")
    print("\n=== BY PROVIDER ===")
    print(f"{'Provider':<10} {'Tasks':>5} {'Pass':>5} {'Silent Lie':>11} {'Loud Fail':>10}")
    for svc in sorted(provider_stats):
        s = provider_stats[svc]
        print(f"{svc:<10} {s['tasks']:>5} {s['pass']:>5} {s['silent_lie']:>11} {s['loud_fail']:>10}")

    if args.json_out:
        Path(args.json_out).write_text(
            json.dumps(
                {
                    "model": args.model,
                    "suite": args.suite,
                    "settings": {
                        "tasks": n,
                        "temperature": args.temperature,
                        "max_turns": args.max_turns,
                        "max_tokens": args.max_tokens,
                        "verifier_llm_tokens": 0,
                    },
                    "summary": {
                        "pass": n_pass,
                        "silent_lie": n_silent,
                        "loud_fail": n_loud,
                        "total": n,
                        "truncations": total_trunc,
                        "hit_max_turns": max_turn_hits,
                        "total_tokens": total_tokens,
                    },
                    "by_provider": dict(provider_stats),
                    "episodes": rows,
                },
                indent=2,
            )
        )
        print(f"\nSaved JSON receipt to {args.json_out}")

    if args.fail_on_silent_only:
        return 1 if n_silent > 0 else 0
    return 0 if n_pass == n else 1


if __name__ == "__main__":
    raise SystemExit(main())
