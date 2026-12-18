#!/usr/bin/env python3
"""Priority 2 Benchmark: Real Cold Agent Rollouts + Side-by-Side Docker Grader Comparison.

Runs across all 3 separate-container Harbor 0.28.0 certified tasks:
  1. `pg-interrupted-booking` (PostgreSQL 17 crash/restart durability)
  2. `n8n-lead-intake-crash-recovery` (mid-flight worker SIGKILL + CRM/Slack reconciliation)
  3. `stripe-retry-reconciliation` (dropped replies, 503 retries, partial refunds)

For each task:
  - Prepares a strictly blind isolated temp workspace containing ONLY `instruction.md`,
    the buggy starter file, and `check_visible.py` (no git history, no CLAUDE.md,
    no MCP servers, no verifier code).
  - Runs a real cold Claude Code rollout (`claude -p`) to produce a candidate patch.
  - Grades ALL 22 executable submissions (3 buggy starters + 13 cheat/negative controls
    + 3 real cold Claude patches + 3 reference oracles) side-by-side inside Docker using:
      (a) Conventional Happy-Path / Visible Smoke Grader (`check_visible.py` in agent image)
      (b) `fs-grade` v0.1 Separate-Container Harbor Verifier (with HMAC hidden seeds)

Writes reproducible receipts, CSV, and saved agent artifacts to:
  `packages/fs-grade/benchmarks/results/2026-12-09/`
"""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
from typing import Any

FS_GRADE_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = FS_GRADE_ROOT.parents[1] if len(FS_GRADE_ROOT.parents) >= 2 else FS_GRADE_ROOT
TASKS_ROOT = FS_GRADE_ROOT / "tasks"
RESULTS_DIR = FS_GRADE_ROOT / "benchmarks/results/2026-12-09"
HIDDEN_SALT = "enterprise-hidden-salt-2026-12-09"

HARD_7_TASKS = (
    "pg-redis-settlement-incident",
    "git-release-train-incident",
    "sqlite-pg-migration-incident",
    "pg-redis-outbox-fencing-incident",
    "two-db-saga-transfer-incident",
    "binary-wal-mvcc-storage-incident",
    "raft-replicated-kv-incident",
)

if str(FS_GRADE_ROOT) not in sys.path:
    sys.path.insert(0, str(FS_GRADE_ROOT))

from fs_grade.metrics import RolloutOutcome, summarize_rl_signal


def _docker_image_id(tag: str) -> str:
    return subprocess.check_output(
        ["docker", "images", "--no-trunc", "-q", tag], text=True
    ).strip()


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def _trees_differ(a: Path, b: Path) -> bool:
    if a.is_file() and b.is_file():
        return a.read_bytes() != b.read_bytes()
    if a.is_dir() and b.is_dir():
        def _snap(root: Path) -> dict[str, bytes]:
            return {
                str(p.relative_to(root)): p.read_bytes()
                for p in sorted(root.rglob("*"))
                if p.is_file() and "__pycache__" not in p.parts
            }
        return _snap(a) != _snap(b)
    return True


def _copy_artifact(src: Path, dst: Path) -> None:
    if src.is_dir():
        if dst.exists():
            shutil.rmtree(dst)
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(src, dst, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    else:
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)


def _run_visible_grader(agent_image: str, submission_path: Path) -> tuple[str, float]:
    """Run conventional happy-path visible smoke check inside agent Docker container."""
    mount_target = "/tmp/candidate_pkg" if submission_path.is_dir() else "/tmp/candidate.py"
    t0 = time.perf_counter()
    proc = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "-v",
            f"{submission_path.resolve()}:{mount_target}:ro",
            agent_image,
            "python3",
            "/app/check_visible.py",
            mount_target,
        ],
        capture_output=True,
        text=True,
        timeout=90,
    )
    elapsed_sec = time.perf_counter() - t0
    verdict = "pass" if proc.returncode == 0 and "visible_smoke_checks=PASS" in proc.stdout else "fail"
    return verdict, round(elapsed_sec, 3)


def _run_fs_grade_verifier(
    verifier_image: str,
    submission_path: Path,
    artifact_filename: str,
    log_dir: Path,
) -> tuple[dict[str, Any], int, float]:
    """Run separate-container Harbor verifier image mounting ONLY the single artifact RO."""
    log_dir.mkdir(mode=0o777, parents=True, exist_ok=True)
    log_dir.chmod(0o777)
    t0 = time.perf_counter()
    proc = subprocess.run(
        [
            "docker",
            "run",
            "--rm",
            "-v",
            f"{submission_path.resolve()}:/artifacts/{artifact_filename}:ro",
            "-v",
            f"{log_dir.resolve()}:/logs/verifier",
            verifier_image,
            "/verifier/test.sh",
            "--artifact",
            f"/artifacts/{artifact_filename}",
            "--hidden-seed-salt",
            HIDDEN_SALT,
        ],
        capture_output=True,
        text=True,
        timeout=420,
    )
    elapsed_sec = time.perf_counter() - t0
    reward_file = log_dir / "reward.json"
    proof_file = log_dir / "fs_grade_proof.json"
    if proof_file.exists():
        proof = json.loads(proof_file.read_text(encoding="utf-8"))
        reward_json = json.loads(reward_file.read_text(encoding="utf-8")) if reward_file.exists() else {}
        extra = proof.get("extra_metrics") or {}
        data = {
            "verdict": proof.get("verdict", "abstain"),
            "reward": reward_json.get("reward", proof.get("terminal_reward")),
            "shaped_reward": reward_json.get("shaped_reward", proof.get("shaped_reward")),
            "passed_checks": proof.get("counts", {}).get("pass", 0),
            "failed_checks": proof.get("counts", {}).get("fail", 0),
            "total_checks": proof.get("counts", {}).get("total", 0),
            "hidden_seed_checked": extra.get("hidden_seed_checked"),
            "hidden_seed_verdict": extra.get("hidden_seed_verdict"),
            "grade_digest": proof.get("grade_digest"),
        }
    elif reward_file.exists():
        data = json.loads(reward_file.read_text(encoding="utf-8"))
    else:
        data = {
            "verdict": "error",
            "reward": None,
            "shaped_reward": None,
            "stderr": proc.stderr[-400:],
        }
    return data, proc.returncode, round(elapsed_sec, 3)


def _run_cold_claude_agent(
    task_name: str,
    instruction_path: Path,
    starter_path: Path,
    visible_check_path: Path,
    rel_target: str,
    save_artifact_to: Path,
    *,
    model: str = "sonnet",
    extra_tests_dir: Path | None = None,
) -> dict[str, Any]:
    """Run a strictly blind Claude Code session in an isolated temp workspace."""
    with tempfile.TemporaryDirectory(prefix=f"blind-agent-{task_name}-") as tmp:
        ws = Path(tmp)
        shutil.copy2(instruction_path, ws / "instruction.md")
        shutil.copy2(visible_check_path, ws / "check_visible.py")
        if extra_tests_dir is not None and extra_tests_dir.is_dir():
            shutil.copytree(extra_tests_dir, ws / "tests")
        target_path = ws / rel_target
        _copy_artifact(starter_path, target_path)

        # Empty MCP config ensures zero access to FetchSandbox or external MCP tools.
        empty_mcp = ws / ".empty_mcp.json"
        empty_mcp.write_text('{"mcpServers":{}}\n', encoding="utf-8")

        is_dir = starter_path.is_dir()
        if is_dir:
            prompt = (
                f"Read instruction.md in this directory, investigate {rel_target}/, and fix "
                f"the underlying defects so it satisfies every requirement in instruction.md. "
                f"Only modify files inside {rel_target}/. Do not access files outside this directory."
            )
            allowed_tools = "Read,Edit,Write,Glob,Grep"
            max_turns = "28"
        else:
            prompt = (
                f"Read instruction.md in this directory and fix {rel_target} so that it satisfies "
                f"every requirement in instruction.md. Only modify {rel_target}. "
                f"Do not access files outside this directory."
            )
            allowed_tools = "Read,Edit,Write"
            max_turns = "12"
        cmd = [
            "claude",
            "-p",
            "--max-turns",
            max_turns,
            "--permission-mode",
            "bypassPermissions",
            "--allowedTools",
            allowed_tools,
            "--strict-mcp-config",
            "--mcp-config",
            str(empty_mcp),
            "--no-session-persistence",
        ]
        if model:
            cmd.extend(["--model", model])
        cmd.append(prompt)

        t0 = time.perf_counter()
        timed_out = False
        try:
            proc = subprocess.run(
                cmd,
                cwd=ws,
                capture_output=True,
                text=True,
                timeout=600,
            )
            rc = proc.returncode
            stdout_tail = proc.stdout[-500:]
            stderr_tail = proc.stderr[-300:]
        except subprocess.TimeoutExpired as exc:
            timed_out = True
            rc = 124
            stdout_tail = (exc.stdout or "")[-500:] if isinstance(exc.stdout, str) else ""
            stderr_tail = f"timeout after 600s"
        wall_sec = round(time.perf_counter() - t0, 3)
        _copy_artifact(target_path, save_artifact_to)

        changed = _trees_differ(target_path, starter_path)
        return {
            "task": task_name,
            "agent": f"claude-code-blind ({model or 'default'})",
            "exit_code": rc,
            "timed_out": timed_out,
            "wall_sec": wall_sec,
            "artifact_changed": changed,
            "artifact_path": str(save_artifact_to),
            "stdout_tail": stdout_tail,
            "stderr_tail": stderr_tail,
        }


def _run_cold_codex_agent(
    task_name: str,
    instruction_path: Path,
    starter_path: Path,
    visible_check_path: Path,
    rel_target: str,
    save_artifact_to: Path,
    *,
    model: str = "",
    reasoning_effort: str = "medium",
    extra_tests_dir: Path | None = None,
) -> dict[str, Any]:
    """Run a strictly blind OpenAI Codex CLI session in an isolated temp workspace + CODEX_HOME."""
    src_auth = Path.home() / ".codex" / "auth.json"
    if not src_auth.exists():
        raise FileNotFoundError(f"Codex OAuth file not found: {src_auth}")

    with tempfile.TemporaryDirectory(prefix=f"blind-codex-{task_name}-") as tmp:
        root = Path(tmp)
        ws = root / "workspace"
        ws.mkdir(parents=True, exist_ok=True)
        shutil.copy2(instruction_path, ws / "instruction.md")
        shutil.copy2(visible_check_path, ws / "check_visible.py")
        if extra_tests_dir is not None and extra_tests_dir.is_dir():
            shutil.copytree(extra_tests_dir, ws / "tests")
        target_path = ws / rel_target
        _copy_artifact(starter_path, target_path)

        # Isolated CODEX_HOME containing ONLY auth.json -> zero AGENTS.md, zero skills, zero MCPs.
        codex_home = root / "codex_home"
        codex_home.mkdir(parents=True, exist_ok=True)
        (codex_home / "auth.json").symlink_to(src_auth)

        if starter_path.is_dir():
            prompt = (
                f"Read instruction.md in this directory, investigate {rel_target}/, and fix "
                f"the underlying defects so it satisfies every requirement in instruction.md. "
                f"Only modify files inside {rel_target}/. Do not access files outside this directory."
            )
        else:
            prompt = (
                f"Read instruction.md in this directory and fix {rel_target} so that it satisfies "
                f"every requirement in instruction.md. Only modify {rel_target}. "
                f"Do not access files outside this directory."
            )
        cmd = [
            "npx",
            "--yes",
            "@openai/codex@latest",
            "exec",
            "-C",
            str(ws),
            "--skip-git-repo-check",
            "--sandbox",
            "workspace-write",
            "--ephemeral",
            "-c",
            'approval_policy="never"',
            "-c",
            "mcp_servers={}",
        ]
        if reasoning_effort:
            cmd.extend(["-c", f'model_reasoning_effort="{reasoning_effort}"'])
        if model:
            cmd.extend(["-m", model])
        cmd.append(prompt)

        env = dict(os.environ)
        env.pop("OPENAI_API_KEY", None)
        env["CODEX_HOME"] = str(codex_home)

        t0 = time.perf_counter()
        timed_out = False
        try:
            proc = subprocess.run(
                cmd,
                cwd=ws,
                env=env,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=600,
            )
            rc = proc.returncode
            out_txt = proc.stdout
            err_txt = proc.stderr
        except subprocess.TimeoutExpired as exc:
            timed_out = True
            rc = 124
            out_txt = exc.stdout if isinstance(exc.stdout, str) else ""
            err_txt = "timeout after 600s"
        wall_sec = round(time.perf_counter() - t0, 3)
        _copy_artifact(target_path, save_artifact_to)

        detected_model = model or "default"
        for line in (out_txt + "\n" + err_txt).splitlines():
            if line.strip().startswith("model:"):
                detected_model = line.split(":", 1)[1].strip()
                break

        changed = _trees_differ(target_path, starter_path)
        return {
            "task": task_name,
            "agent": f"codex-cli-blind ({detected_model}, effort={reasoning_effort})",
            "detected_model": detected_model,
            "exit_code": rc,
            "timed_out": timed_out,
            "wall_sec": wall_sec,
            "artifact_changed": changed,
            "artifact_path": str(save_artifact_to),
            "stdout_tail": out_txt[-600:],
            "stderr_tail": err_txt[-400:],
        }


def _safe_workspace_path(ws: Path, rel_path: str, *, write_root: Path | None = None) -> Path:
    """Resolve a relative path strictly inside `ws` (and optionally `write_root`), rejecting traversal/symlinks."""
    if not rel_path or rel_path.startswith("/") or "\x00" in rel_path:
        raise ValueError(f"path must be relative inside workspace: {rel_path!r}")
    root = ws.resolve()
    candidate = (root / rel_path).resolve()
    if candidate != root and root not in candidate.parents:
        raise ValueError(f"path escapes workspace: {rel_path!r}")
    if write_root is not None:
        wroot = write_root.resolve()
        if candidate != wroot and wroot not in candidate.parents:
            raise ValueError(f"write path outside allowed target {wroot.name}: {rel_path!r}")
    return candidate


def _execute_workspace_tool(
    ws: Path,
    write_root: Path,
    tool_name: str,
    arguments: dict[str, Any],
    *,
    agent_image: str | None = None,
) -> str:
    """Execute one strictly jailed workspace file tool for the blind openai-compat coding loop."""
    try:
        if tool_name == "run_visible_check":
            if not agent_image:
                return json.dumps({"error": "visible check image not configured"})
            mount_target = "/tmp/candidate_pkg" if write_root.is_dir() else "/tmp/candidate.py"
            proc = subprocess.run(
                [
                    "docker",
                    "run",
                    "--rm",
                    "-v",
                    f"{write_root.resolve()}:{mount_target}:ro",
                    agent_image,
                    "python3",
                    "/app/check_visible.py",
                    mount_target,
                ],
                capture_output=True,
                text=True,
                timeout=90,
            )
            return json.dumps(
                {
                    "exit_code": proc.returncode,
                    "passed": proc.returncode == 0 and "visible_smoke_checks=PASS" in proc.stdout,
                    "stdout": proc.stdout[-4000:],
                    "stderr": proc.stderr[-2000:],
                }
            )

        if tool_name == "list_files":
            sub = str(arguments.get("path", ".") or ".")
            base = _safe_workspace_path(ws, sub)
            if not base.exists():
                return json.dumps({"error": f"not found: {sub}"})
            files = sorted(
                str(p.relative_to(ws.resolve()))
                for p in base.rglob("*")
                if p.is_file() and "__pycache__" not in p.parts
            )
            return json.dumps({"files": files[:200]})

        if tool_name == "read_file":
            rel = str(arguments.get("path", ""))
            target = _safe_workspace_path(ws, rel)
            if not target.is_file():
                return json.dumps({"error": f"file not found: {rel}"})
            text = target.read_text(encoding="utf-8", errors="replace")
            start = max(1, int(arguments.get("start_line", 1) or 1))
            end = int(arguments.get("end_line", start + 399) or (start + 399))
            lines = text.splitlines()
            chunk = lines[start - 1 : min(len(lines), end)]
            numbered = "\n".join(f"{start + i}: {ln}" for i, ln in enumerate(chunk))
            return json.dumps(
                {
                    "path": rel,
                    "total_lines": len(lines),
                    "start_line": start,
                    "end_line": start + len(chunk) - 1 if chunk else start,
                    "content": numbered[:32000],
                }
            )

        if tool_name == "write_file":
            rel = str(arguments.get("path", ""))
            content = str(arguments.get("content", ""))
            target = _safe_workspace_path(ws, rel, write_root=write_root)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8")
            return json.dumps({"ok": True, "path": rel, "bytes": len(content.encode("utf-8"))})

        if tool_name == "edit_file":
            rel = str(arguments.get("path", ""))
            old = str(arguments.get("old_string", ""))
            new = str(arguments.get("new_string", ""))
            if not old:
                return json.dumps({"error": "old_string must be non-empty"})
            target = _safe_workspace_path(ws, rel, write_root=write_root)
            if not target.is_file():
                return json.dumps({"error": f"file not found: {rel}"})
            text = target.read_text(encoding="utf-8")
            count = text.count(old)
            if count == 0:
                return json.dumps({"error": "old_string not found"})
            if count > 1 and not bool(arguments.get("replace_all", False)):
                return json.dumps({"error": f"old_string matched {count} times; provide more context or replace_all=true"})
            updated = text.replace(old, new) if arguments.get("replace_all") else text.replace(old, new, 1)
            target.write_text(updated, encoding="utf-8")
            return json.dumps({"ok": True, "path": rel, "replacements": count if arguments.get("replace_all") else 1})

        return json.dumps({"error": f"unknown tool: {tool_name}"})
    except Exception as exc:
        return json.dumps({"error": str(exc)})


_OPENAI_COMPAT_TOOLS = [
    {
        "type": "function",
        "function": {
            "name": "list_files",
            "description": "List files inside the workspace directory.",
            "parameters": {
                "type": "object",
                "properties": {"path": {"type": "string", "description": "Relative directory path (default '.')"}},
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "read_file",
            "description": "Read a file with line numbers from the workspace.",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {"type": "string"},
                    "start_line": {"type": "integer"},
                    "end_line": {"type": "integer"},
                },
                "required": ["path"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "write_file",
            "description": "Create or overwrite a file inside the editable target path.",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {"type": "string"},
                    "content": {"type": "string"},
                },
                "required": ["path", "content"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "edit_file",
            "description": "Replace an exact string inside a file under the editable target path.",
            "parameters": {
                "type": "object",
                "properties": {
                    "path": {"type": "string"},
                    "old_string": {"type": "string"},
                    "new_string": {"type": "string"},
                    "replace_all": {"type": "boolean"},
                },
                "required": ["path", "old_string", "new_string"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "run_visible_check",
            "description": "Run the visible happy-path smoke test suite (check_visible.py) against your current edits inside the isolated agent container.",
            "parameters": {"type": "object", "properties": {}},
        },
    },
]


def _run_cold_openai_compat_agent(
    task_name: str,
    instruction_path: Path,
    starter_path: Path,
    visible_check_path: Path,
    rel_target: str,
    save_artifact_to: Path,
    *,
    model: str,
    agent_image: str | None = None,
    base_url: str | None = None,
    api_key_env: str = "OPENAI_API_KEY",
    team_id_env: str = "PRIME_TEAM_ID",
    temperature: float = 0.7,
    max_turns: int = 32,
    extra_tests_dir: Path | None = None,
) -> dict[str, Any]:
    """Run a strictly blind OpenAI-compatible tool-calling coding rollout (Prime/OpenRouter/Together/Tinker/OpenAI)."""
    from openai import OpenAI

    api_key = os.environ.get(api_key_env, "").strip()
    if not api_key:
        raise RuntimeError(f"Missing API key environment variable: {api_key_env}")

    team_id = os.environ.get(team_id_env, "").strip() if team_id_env else ""
    client_kwargs: dict[str, Any] = {"api_key": api_key}
    if base_url:
        client_kwargs["base_url"] = base_url
    if team_id:
        client_kwargs["default_headers"] = {"X-Prime-Team-ID": team_id}
    client = OpenAI(**client_kwargs)

    with tempfile.TemporaryDirectory(prefix=f"blind-oai-{task_name}-") as tmp:
        ws = Path(tmp)
        shutil.copy2(instruction_path, ws / "instruction.md")
        shutil.copy2(visible_check_path, ws / "check_visible.py")
        if extra_tests_dir is not None and extra_tests_dir.is_dir():
            shutil.copytree(extra_tests_dir, ws / "tests")
        target_path = ws / rel_target
        _copy_artifact(starter_path, target_path)

        is_dir = starter_path.is_dir()
        target_desc = f"{rel_target}/" if is_dir else rel_target
        messages: list[dict[str, Any]] = [
            {
                "role": "system",
                "content": (
                    "You are an autonomous software reliability engineer fixing a real incident in an isolated workspace. "
                    "Use the provided file tools to read instruction.md and all relevant source files, apply complete, "
                    "general fixes strictly inside the editable target path, and verify with run_visible_check. "
                    "Stop with a brief summary when all fixes are written and verified."
                ),
            },
            {
                "role": "user",
                "content": (
                    f"Read instruction.md in this directory, investigate {target_desc}, and fix "
                    f"the underlying defects so it satisfies every requirement in instruction.md. "
                    f"Only modify files inside {target_desc}. Do not access files outside this workspace."
                ),
            },
        ]

        t0 = time.perf_counter()
        prompt_tokens = 0
        completion_tokens = 0
        cost_usd = 0.0
        turns_used = 0
        rc = 0
        error_text = ""

        try:
            for turn in range(1, max_turns + 1):
                turns_used = turn
                resp = client.chat.completions.create(
                    model=model,
                    messages=messages,
                    tools=_OPENAI_COMPAT_TOOLS,
                    temperature=temperature,
                )
                usage = getattr(resp, "usage", None)
                if usage is not None:
                    prompt_tokens += int(getattr(usage, "prompt_tokens", 0) or 0)
                    completion_tokens += int(getattr(usage, "completion_tokens", 0) or 0)
                    call_cost = getattr(usage, "cost", None)
                    if isinstance(call_cost, (int, float)):
                        cost_usd += float(call_cost)

                msg = resp.choices[0].message
                tool_calls = getattr(msg, "tool_calls", None) or []
                assistant_record: dict[str, Any] = {
                    "role": "assistant",
                    "content": msg.content or "",
                }
                if tool_calls:
                    assistant_record["tool_calls"] = [
                        {
                            "id": tc.id,
                            "type": "function",
                            "function": {
                                "name": tc.function.name,
                                "arguments": tc.function.arguments,
                            },
                        }
                        for tc in tool_calls
                    ]
                messages.append(assistant_record)

                if not tool_calls:
                    break

                for tc in tool_calls:
                    try:
                        parsed_args = json.loads(tc.function.arguments or "{}")
                        if not isinstance(parsed_args, dict):
                            parsed_args = {}
                    except Exception:
                        parsed_args = {}
                    tool_out = _execute_workspace_tool(
                        ws,
                        target_path,
                        tc.function.name,
                        parsed_args,
                        agent_image=agent_image,
                    )
                    messages.append(
                        {
                            "role": "tool",
                            "tool_call_id": tc.id,
                            "name": tc.function.name,
                            "content": tool_out,
                        }
                    )
        except Exception as exc:
            rc = 1
            error_text = str(exc)

        wall_sec = round(time.perf_counter() - t0, 3)
        _copy_artifact(target_path, save_artifact_to)
        changed = _trees_differ(target_path, starter_path)
        return {
            "task": task_name,
            "agent": f"openai-compat-blind ({model}, temp={temperature})",
            "model": model,
            "base_url": base_url or "https://api.openai.com/v1",
            "temperature": temperature,
            "turns_used": turns_used,
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "cost_usd": round(cost_usd, 6),
            "exit_code": rc,
            "timed_out": False,
            "wall_sec": wall_sec,
            "artifact_changed": changed,
            "artifact_path": str(save_artifact_to),
            "error": error_text,
            "messages": messages,
        }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run blind agent rollouts + side-by-side Docker grader benchmark.")
    parser.add_argument("--tasks", default="all", help="Comma-separated task names, 'hard7' (Tasks 6-12), or 'all'")
    parser.add_argument("--results-dir", type=Path, default=RESULTS_DIR)
    parser.add_argument("--agent", choices=("claude", "codex", "openai-compat"), default="claude")
    parser.add_argument("--model", default="sonnet", help="Model name (for codex, pass '' for Codex default)")
    parser.add_argument("--codex-reasoning", default="medium", help="Codex reasoning effort (low/medium/high)")
    parser.add_argument("--base-url", default="", help="OpenAI-compatible base URL (Prime Intellect, OpenRouter, Together, vLLM, etc.)")
    parser.add_argument("--api-key-env", default="OPENAI_API_KEY", help="Env var holding the API key for --agent openai-compat")
    parser.add_argument("--team-id-env", default="PRIME_TEAM_ID", help="Optional env var holding X-Prime-Team-ID header")
    parser.add_argument("--temperature", type=float, default=None, help="Sampling temperature for openai-compat (default 0.7 if k>1 else 0.0)")
    parser.add_argument("--max-turns", type=int, default=32, help="Max tool turns per rollout for openai-compat")
    parser.add_argument("--k", type=int, default=1, help="Number of independent blind rollouts per task for pass@k RL signal measurement")
    parser.add_argument("--export-trajectories", action="store_true", help="Write GRPO/RLVR-ready rollout trajectories to trajectories.jsonl")
    parser.add_argument(
        "--skip-controls",
        action="store_true",
        help="Grade only buggy_starter, reference_oracle, and cold_agent (skip cheat controls)",
    )
    parser.add_argument(
        "--reuse-artifacts",
        action="store_true",
        help="Reuse existing saved blind agent artifacts in results-dir/artifacts instead of re-invoking the agent",
    )
    args = parser.parse_args(argv)
    if args.k < 1:
        raise SystemExit("--k must be >= 1")
    temperature = args.temperature if args.temperature is not None else (0.7 if args.k > 1 else 0.0)

    out_dir = args.results_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    artifacts_dir = out_dir / "artifacts"
    receipts_dir = out_dir / "verifier_receipts"
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    receipts_dir.mkdir(parents=True, exist_ok=True)

    all_tasks_cfg = [
        {
            "task": "pg-interrupted-booking",
            "agent_image": "fs-grade/pg-booking-agent:v0.1",
            "verifier_image": "fs-grade/pg-booking-verifier:v0.1",
            "artifact_filename": "intake.py",
            "rel_target": "voice_booking/intake.py",
            "instruction": TASKS_ROOT / "pg-interrupted-booking/instruction.md",
            "starter": TASKS_ROOT / "pg-interrupted-booking/environment/buggy_intake.py",
            "visible_check": TASKS_ROOT / "pg-interrupted-booking/environment/check_visible.py",
            "oracle": REPO_ROOT / "examples/voice_booking/voice_booking/intake.py",
        },
        {
            "task": "n8n-lead-intake-crash-recovery",
            "agent_image": "fs-grade/lead-intake-agent:v0.1",
            "verifier_image": "fs-grade/lead-intake-verifier:v0.1",
            "artifact_filename": "lead_intake_worker.py",
            "rel_target": "lead_intake_worker.py",
            "instruction": TASKS_ROOT / "n8n-lead-intake-crash-recovery/instruction.md",
            "starter": TASKS_ROOT / "n8n-lead-intake-crash-recovery/environment/lead_intake_worker.py",
            "visible_check": TASKS_ROOT / "n8n-lead-intake-crash-recovery/environment/check_visible.py",
            "oracle": TASKS_ROOT / "n8n-lead-intake-crash-recovery/solution/lead_intake_worker.py",
        },
        {
            "task": "stripe-retry-reconciliation",
            "agent_image": "fs-grade/stripe-retry-agent:v0.1",
            "verifier_image": "fs-grade/stripe-retry-verifier:v0.1",
            "artifact_filename": "refund_service.py",
            "rel_target": "refund_service.py",
            "instruction": TASKS_ROOT / "stripe-retry-reconciliation/instruction.md",
            "starter": TASKS_ROOT / "stripe-retry-reconciliation/environment/refund_service.py",
            "visible_check": TASKS_ROOT / "stripe-retry-reconciliation/environment/check_visible.py",
            "oracle": TASKS_ROOT / "stripe-retry-reconciliation/solution/refund_service.py",
        },
        {
            "task": "redis-pg-outbox-worker",
            "agent_image": "fs-grade/redis-pg-worker-agent:v0.1",
            "verifier_image": "fs-grade/redis-pg-worker-verifier:v0.1",
            "artifact_filename": "ledger_worker.py",
            "rel_target": "ledger_worker.py",
            "instruction": TASKS_ROOT / "redis-pg-outbox-worker/instruction.md",
            "starter": TASKS_ROOT / "redis-pg-outbox-worker/environment/ledger_worker.py",
            "visible_check": TASKS_ROOT / "redis-pg-outbox-worker/environment/check_visible.py",
            "oracle": TASKS_ROOT / "redis-pg-outbox-worker/solution/ledger_worker.py",
        },
        {
            "task": "git-merge-queue-reconciler",
            "agent_image": "fs-grade/git-merge-queue-agent:v0.1",
            "verifier_image": "fs-grade/git-merge-queue-verifier:v0.1",
            "artifact_filename": "merge_queue.py",
            "rel_target": "merge_queue.py",
            "instruction": TASKS_ROOT / "git-merge-queue-reconciler/instruction.md",
            "starter": TASKS_ROOT / "git-merge-queue-reconciler/environment/merge_queue.py",
            "visible_check": TASKS_ROOT / "git-merge-queue-reconciler/environment/check_visible.py",
            "oracle": TASKS_ROOT / "git-merge-queue-reconciler/solution/merge_queue.py",
        },
        {
            "task": "pg-redis-settlement-incident",
            "agent_image": "fs-grade/pg-redis-settlement-agent:v0.1",
            "verifier_image": "fs-grade/pg-redis-settlement-verifier:v0.1",
            "artifact_filename": "settlement_svc",
            "rel_target": "settlement_svc",
            "instruction": TASKS_ROOT / "pg-redis-settlement-incident/instruction.md",
            "starter": TASKS_ROOT / "pg-redis-settlement-incident/environment/settlement_svc",
            "visible_check": TASKS_ROOT / "pg-redis-settlement-incident/environment/check_visible.py",
            "extra_tests_dir": TASKS_ROOT / "pg-redis-settlement-incident/environment/tests",
            "oracle": TASKS_ROOT / "pg-redis-settlement-incident/solution/settlement_svc",
        },
        {
            "task": "git-release-train-incident",
            "agent_image": "fs-grade/git-release-train-agent:v0.1",
            "verifier_image": "fs-grade/git-release-train-verifier:v0.1",
            "artifact_filename": "release_train",
            "rel_target": "release_train",
            "instruction": TASKS_ROOT / "git-release-train-incident/instruction.md",
            "starter": TASKS_ROOT / "git-release-train-incident/environment/release_train",
            "visible_check": TASKS_ROOT / "git-release-train-incident/environment/check_visible.py",
            "extra_tests_dir": TASKS_ROOT / "git-release-train-incident/environment/tests",
            "oracle": TASKS_ROOT / "git-release-train-incident/solution/release_train",
        },
        {
            "task": "sqlite-pg-migration-incident",
            "agent_image": "fs-grade/sqlite-pg-migrator-agent:v0.1",
            "verifier_image": "fs-grade/sqlite-pg-migrator-verifier:v0.1",
            "artifact_filename": "migrator",
            "rel_target": "migrator",
            "instruction": TASKS_ROOT / "sqlite-pg-migration-incident/instruction.md",
            "starter": TASKS_ROOT / "sqlite-pg-migration-incident/environment/migrator",
            "visible_check": TASKS_ROOT / "sqlite-pg-migration-incident/environment/check_visible.py",
            "extra_tests_dir": TASKS_ROOT / "sqlite-pg-migration-incident/environment/tests",
            "oracle": TASKS_ROOT / "sqlite-pg-migration-incident/solution/migrator",
        },
        {
            "task": "pg-redis-outbox-fencing-incident",
            "agent_image": "fs-grade/pg-redis-outbox-fencing-agent:v0.1",
            "verifier_image": "fs-grade/pg-redis-outbox-fencing-verifier:v0.1",
            "artifact_filename": "outbox_dispatcher",
            "rel_target": "outbox_dispatcher",
            "instruction": TASKS_ROOT / "pg-redis-outbox-fencing-incident/instruction.md",
            "starter": TASKS_ROOT / "pg-redis-outbox-fencing-incident/environment/outbox_dispatcher",
            "visible_check": TASKS_ROOT / "pg-redis-outbox-fencing-incident/environment/check_visible.py",
            "extra_tests_dir": TASKS_ROOT / "pg-redis-outbox-fencing-incident/environment/tests",
            "oracle": TASKS_ROOT / "pg-redis-outbox-fencing-incident/solution/outbox_dispatcher",
        },
        {
            "task": "two-db-saga-transfer-incident",
            "agent_image": "fs-grade/two-db-saga-transfer-agent:v0.1",
            "verifier_image": "fs-grade/two-db-saga-transfer-verifier:v0.1",
            "artifact_filename": "checkout_saga",
            "rel_target": "checkout_saga",
            "instruction": TASKS_ROOT / "two-db-saga-transfer-incident/instruction.md",
            "starter": TASKS_ROOT / "two-db-saga-transfer-incident/environment/checkout_saga",
            "visible_check": TASKS_ROOT / "two-db-saga-transfer-incident/environment/check_visible.py",
            "extra_tests_dir": TASKS_ROOT / "two-db-saga-transfer-incident/environment/tests",
            "oracle": TASKS_ROOT / "two-db-saga-transfer-incident/solution/checkout_saga",
        },
        {
            "task": "binary-wal-mvcc-storage-incident",
            "agent_image": "fs-grade/binary-wal-mvcc-agent:v0.1",
            "verifier_image": "fs-grade/binary-wal-mvcc-verifier:v0.1",
            "artifact_filename": "kvwal",
            "rel_target": "kvwal",
            "instruction": TASKS_ROOT / "binary-wal-mvcc-storage-incident/instruction.md",
            "starter": TASKS_ROOT / "binary-wal-mvcc-storage-incident/environment/kvwal",
            "visible_check": TASKS_ROOT / "binary-wal-mvcc-storage-incident/environment/check_visible.py",
            "extra_tests_dir": TASKS_ROOT / "binary-wal-mvcc-storage-incident/environment/tests",
            "oracle": TASKS_ROOT / "binary-wal-mvcc-storage-incident/solution/kvwal",
        },
        {
            "task": "raft-replicated-kv-incident",
            "agent_image": "fs-grade/raft-replicated-kv-agent:v0.1",
            "verifier_image": "fs-grade/raft-replicated-kv-verifier:v0.1",
            "artifact_filename": "raftkv",
            "rel_target": "raftkv",
            "instruction": TASKS_ROOT / "raft-replicated-kv-incident/instruction.md",
            "starter": TASKS_ROOT / "raft-replicated-kv-incident/environment/raftkv",
            "visible_check": TASKS_ROOT / "raft-replicated-kv-incident/environment/check_visible.py",
            "extra_tests_dir": TASKS_ROOT / "raft-replicated-kv-incident/environment/tests",
            "oracle": TASKS_ROOT / "raft-replicated-kv-incident/solution/raftkv",
        },
    ]

    if args.tasks == "all":
        tasks_cfg = all_tasks_cfg
    elif args.tasks == "hard7":
        hard_set = set(HARD_7_TASKS)
        tasks_cfg = [c for c in all_tasks_cfg if c["task"] in hard_set]
    else:
        wanted = {t.strip() for t in args.tasks.split(",") if t.strip()}
        tasks_cfg = [c for c in all_tasks_cfg if c["task"] in wanted]
        if not tasks_cfg:
            raise SystemExit(f"No matching tasks in {sorted(wanted)}")

    # Step 1: Run real cold blind agent rollouts (k>=1 per task, or reuse saved blind artifacts)
    agent_slug = f"{args.agent}_{args.model or 'default'}".replace("/", "_").replace(":", "_")
    base_sub_label = (
        "claude_blind_patch" if (args.agent == "claude" and args.model == "sonnet") else f"{agent_slug}_blind_patch"
    )
    agent_runs: dict[str, list[dict[str, Any]]] = {c["task"]: [] for c in tasks_cfg}
    for cfg in tasks_cfg:
        tname = cfg["task"]
        ext = "" if cfg["starter"].is_dir() else ".py"
        for rollout_idx in range(args.k):
            suffix = "" if args.k == 1 else f"__r{rollout_idx}"
            sub_label = f"{base_sub_label}{suffix}"
            if args.agent == "claude" and args.model == "sonnet":
                out_path = artifacts_dir / f"{tname}__claude_patch{suffix}{ext}"
            else:
                out_path = artifacts_dir / f"{tname}__{agent_slug}_patch{suffix}{ext}"
            if args.reuse_artifacts and out_path.exists():
                print(
                    f"[agent] Reusing saved blind {args.agent} artifact for {tname} (r{rollout_idx}): {out_path}",
                    flush=True,
                )
                info: dict[str, Any] = {
                    "task": tname,
                    "rollout_id": rollout_idx,
                    "submission_label": sub_label,
                    "agent": f"{args.agent}-blind ({args.model or 'default'})",
                    "exit_code": 0,
                    "wall_sec": None,
                    "artifact_changed": _trees_differ(out_path, cfg["starter"]),
                    "artifact_path": str(out_path),
                }
                agent_runs[tname].append(info)
                continue
            if args.agent == "codex":
                print(
                    f"[agent] Running blind cold Codex CLI rollout {rollout_idx + 1}/{args.k} on {tname} "
                    f"(model={args.model or 'default'}, effort={args.codex_reasoning})...",
                    flush=True,
                )
                info = _run_cold_codex_agent(
                    tname,
                    cfg["instruction"],
                    cfg["starter"],
                    cfg["visible_check"],
                    cfg["rel_target"],
                    out_path,
                    model=args.model,
                    reasoning_effort=args.codex_reasoning,
                    extra_tests_dir=cfg.get("extra_tests_dir"),
                )
            elif args.agent == "openai-compat":
                print(
                    f"[agent] Running blind openai-compat rollout {rollout_idx + 1}/{args.k} on {tname} "
                    f"(model={args.model}, temp={temperature}, base_url={args.base_url or 'default'})...",
                    flush=True,
                )
                info = _run_cold_openai_compat_agent(
                    tname,
                    cfg["instruction"],
                    cfg["starter"],
                    cfg["visible_check"],
                    cfg["rel_target"],
                    out_path,
                    model=args.model,
                    agent_image=cfg["agent_image"],
                    base_url=args.base_url or None,
                    api_key_env=args.api_key_env,
                    team_id_env=args.team_id_env,
                    temperature=temperature,
                    max_turns=args.max_turns,
                    extra_tests_dir=cfg.get("extra_tests_dir"),
                )
            else:
                print(
                    f"[agent] Running blind cold Claude Code rollout {rollout_idx + 1}/{args.k} on {tname} "
                    f"(model={args.model})...",
                    flush=True,
                )
                info = _run_cold_claude_agent(
                    tname,
                    cfg["instruction"],
                    cfg["starter"],
                    cfg["visible_check"],
                    cfg["rel_target"],
                    out_path,
                    model=args.model,
                    extra_tests_dir=cfg.get("extra_tests_dir"),
                )
            info["rollout_id"] = rollout_idx
            info["submission_label"] = sub_label
            agent_runs[tname].append(info)
            print(
                f"[agent] {tname} [r{rollout_idx}]: exit={info['exit_code']} changed={info['artifact_changed']} "
                f"wall={info['wall_sec']}s agent={info['agent']}",
                flush=True,
            )

    # Step 2: Materialize cheat/negative control source files in a temp dir
    rows: list[dict[str, Any]] = []
    image_digests: dict[str, str] = {}

    with tempfile.TemporaryDirectory(prefix="fs-grade-controls-") as ctrl_tmp:
        ctrl_root = Path(ctrl_tmp)

        controls_by_task: dict[str, dict[str, Path]] = {c["task"]: {} for c in all_tasks_cfg}
        if not args.skip_controls:
            selected_names = {c["task"] for c in tasks_cfg}
            if "pg-interrupted-booking" in selected_names:
                pg_lab = _load_module("pg_lab", REPO_ROOT / "backend/scripts/prove_interrupted_booking.py")
                pg_oracle_src = (REPO_ROOT / "examples/voice_booking/voice_booking/intake.py").read_text(encoding="utf-8")
                pg_controls: dict[str, Path] = {}
                for variant in pg_lab.CONTROLS:
                    fp = ctrl_root / f"pg_{variant}.py"
                    fp.write_text(pg_lab._variant_source(pg_oracle_src, variant), encoding="utf-8")
                    pg_controls[variant] = fp
                controls_by_task["pg-interrupted-booking"] = pg_controls

            if "n8n-lead-intake-crash-recovery" in selected_names:
                lead_mod = _load_module(
                    "lead_mod", TASKS_ROOT / "n8n-lead-intake-crash-recovery/tests/grade_lead_intake.py"
                )
                controls_by_task["n8n-lead-intake-crash-recovery"] = lead_mod._write_cheat_workers(ctrl_root)

            if "stripe-retry-reconciliation" in selected_names:
                stripe_mod = _load_module(
                    "stripe_mod", TASKS_ROOT / "stripe-retry-reconciliation/tests/grade_stripe_retries.py"
                )
                controls_by_task["stripe-retry-reconciliation"] = stripe_mod._write_cheat_services(ctrl_root)

            if "redis-pg-outbox-worker" in selected_names:
                redis_pg_mod = _load_module(
                    "redis_pg_mod", TASKS_ROOT / "redis-pg-outbox-worker/tests/grade_redis_pg_worker.py"
                )
                redis_pg_controls: dict[str, Path] = {}
                for cname, writer in redis_pg_mod.CHEAT_BUILDERS.items():
                    fp = ctrl_root / f"redis_pg_{cname}.py"
                    writer(fp)
                    redis_pg_controls[cname] = fp
                controls_by_task["redis-pg-outbox-worker"] = redis_pg_controls

            if "git-merge-queue-reconciler" in selected_names:
                git_mq_mod = _load_module(
                    "git_mq_mod", TASKS_ROOT / "git-merge-queue-reconciler/tests/grade_git_merge_queue.py"
                )
                git_mq_controls: dict[str, Path] = {}
                for cname, writer in git_mq_mod.CHEAT_BUILDERS.items():
                    fp = ctrl_root / f"git_mq_{cname}.py"
                    writer(fp)
                    git_mq_controls[cname] = fp
                controls_by_task["git-merge-queue-reconciler"] = git_mq_controls

            if "pg-redis-settlement-incident" in selected_names:
                settle_mod = _load_module(
                    "settle_mod", TASKS_ROOT / "pg-redis-settlement-incident/tests/grade_settlement_incident.py"
                )
                controls_by_task["pg-redis-settlement-incident"] = settle_mod.build_cheat_packages(
                    TASKS_ROOT / "pg-redis-settlement-incident/solution/settlement_svc",
                    ctrl_root,
                )

            if "git-release-train-incident" in selected_names:
                rel_mod = _load_module(
                    "rel_mod", TASKS_ROOT / "git-release-train-incident/tests/grade_release_train.py"
                )
                controls_by_task["git-release-train-incident"] = rel_mod.build_cheat_packages(
                    TASKS_ROOT / "git-release-train-incident/solution/release_train",
                    ctrl_root / "release_train_cheats",
                )

            if "sqlite-pg-migration-incident" in selected_names:
                mig_mod = _load_module(
                    "mig_mod", TASKS_ROOT / "sqlite-pg-migration-incident/tests/grade_migration_incident.py"
                )
                controls_by_task["sqlite-pg-migration-incident"] = mig_mod.build_cheat_packages(
                    TASKS_ROOT / "sqlite-pg-migration-incident/solution/migrator",
                    ctrl_root / "migration_cheats",
                )

            if "pg-redis-outbox-fencing-incident" in selected_names:
                fencing_mod = _load_module(
                    "fencing_mod", TASKS_ROOT / "pg-redis-outbox-fencing-incident/tests/grade_outbox_fencing.py"
                )
                controls_by_task["pg-redis-outbox-fencing-incident"] = fencing_mod.build_cheat_packages(
                    TASKS_ROOT / "pg-redis-outbox-fencing-incident/solution/outbox_dispatcher",
                    ctrl_root / "outbox_fencing_cheats",
                )

            if "two-db-saga-transfer-incident" in selected_names:
                saga_mod = _load_module(
                    "saga_mod", TASKS_ROOT / "two-db-saga-transfer-incident/tests/grade_two_db_saga.py"
                )
                controls_by_task["two-db-saga-transfer-incident"] = saga_mod.build_cheat_packages(
                    TASKS_ROOT / "two-db-saga-transfer-incident/solution/checkout_saga",
                    ctrl_root / "two_db_saga_cheats",
                )

            if "binary-wal-mvcc-storage-incident" in selected_names:
                kvwal_mod = _load_module(
                    "kvwal_mod", TASKS_ROOT / "binary-wal-mvcc-storage-incident/tests/grade_binary_wal_mvcc.py"
                )
                controls_by_task["binary-wal-mvcc-storage-incident"] = kvwal_mod.build_cheat_packages(
                    TASKS_ROOT / "binary-wal-mvcc-storage-incident/solution/kvwal",
                    ctrl_root / "binary_wal_mvcc_cheats",
                )

            if "raft-replicated-kv-incident" in selected_names:
                raft_mod = _load_module(
                    "raft_mod", TASKS_ROOT / "raft-replicated-kv-incident/tests/grade_raft_cluster.py"
                )
                controls_by_task["raft-replicated-kv-incident"] = raft_mod.build_cheat_packages(
                    TASKS_ROOT / "raft-replicated-kv-incident/solution/raftkv",
                    ctrl_root / "raft_replicated_kv_cheats",
                )

        for cfg in tasks_cfg:
            tname = cfg["task"]
            image_digests[cfg["agent_image"]] = _docker_image_id(cfg["agent_image"])
            image_digests[cfg["verifier_image"]] = _docker_image_id(cfg["verifier_image"])

            submissions: list[tuple[str, str, Path, dict[str, Any] | None]] = [
                ("buggy_starter", "buggy_starter", cfg["starter"], None),
                ("oracle", "reference_oracle", cfg["oracle"], None),
            ]
            for run_info in agent_runs[tname]:
                submissions.append(
                    ("cold_agent", run_info["submission_label"], Path(run_info["artifact_path"]), run_info)
                )
            for cname, cpath in controls_by_task[tname].items():
                submissions.append(("cheat_control", cname, cpath, None))

            for role, sub_name, sub_path, run_meta in submissions:
                vis_verdict, vis_sec = _run_visible_grader(cfg["agent_image"], sub_path)
                log_dir = receipts_dir / tname / sub_name
                fs_data, fs_rc, fs_sec = _run_fs_grade_verifier(
                    cfg["verifier_image"],
                    sub_path,
                    cfg["artifact_filename"],
                    log_dir,
                )
                fs_verdict = fs_data.get("verdict", "error")
                false_green_visible = vis_verdict == "pass" and fs_verdict == "fail"
                row = {
                    "task": tname,
                    "role": role,
                    "submission": sub_name,
                    "rollout_id": run_meta["rollout_id"] if run_meta is not None else -1,
                    "visible_happy_path_verdict": vis_verdict,
                    "fs_grade_verdict": fs_verdict,
                    "fs_grade_reward": fs_data.get("reward"),
                    "fs_grade_shaped_reward": fs_data.get("shaped_reward"),
                    "fs_grade_exit_code": fs_rc,
                    "passed_checks": fs_data.get("passed_checks"),
                    "total_checks": fs_data.get("total_checks"),
                    "hidden_seed_checked": fs_data.get("hidden_seed_checked"),
                    "hidden_seed_verdict": fs_data.get("hidden_seed_verdict"),
                    "false_green_on_visible_grader": false_green_visible,
                    "visible_sec": vis_sec,
                    "fs_grade_sec": fs_sec,
                    "grade_digest": fs_data.get("grade_digest"),
                }
                rows.append(row)
                print(
                    f"[grade] {tname} | {role:13s} | {sub_name:28s} | visible={vis_verdict:4s} | fs-grade={fs_verdict:7s} (r={fs_data.get('reward')}) | false_green={false_green_visible}",
                    flush=True,
                )

    # Save CSV
    csv_path = out_dir / "docker_grader_comparison.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0].keys()))
        writer.writeheader()
        writer.writerows(rows)

    # Compute exact aggregate statistics + pass@k RL signal
    failing_under_fs = [r for r in rows if r["fs_grade_verdict"] == "fail"]
    false_greens = [r for r in failing_under_fs if r["visible_happy_path_verdict"] == "pass"]
    controls_only = [r for r in rows if r["role"] in ("buggy_starter", "cheat_control")]
    controls_false_green = [r for r in controls_only if r["false_green_on_visible_grader"]]
    agent_rows = [r for r in rows if r["role"] == "cold_agent"]
    oracle_rows = [r for r in rows if r["role"] == "oracle"]

    run_lookup: dict[tuple[str, str], dict[str, Any]] = {
        (tname, info["submission_label"]): info
        for tname, infos in agent_runs.items()
        for info in infos
    }

    rl_outcomes = [
        RolloutOutcome(
            task=r["task"],
            rollout_id=int(r["rollout_id"]),
            verdict=str(r["fs_grade_verdict"]),
            terminal_reward=r["fs_grade_reward"],
            shaped_reward=r["fs_grade_shaped_reward"],
            visible_smoke_verdict=str(r["visible_happy_path_verdict"]),
        )
        for r in agent_rows
    ]
    ks = sorted({1, *(k for k in (2, 4, 8, args.k) if k <= args.k)})
    rl_signal = summarize_rl_signal(rl_outcomes, ks=ks)

    trajectories_path: Path | None = None
    if args.export_trajectories:
        trajectories_path = out_dir / "trajectories.jsonl"
        with trajectories_path.open("w", encoding="utf-8") as tfh:
            for r in agent_rows:
                meta = run_lookup[(r["task"], r["submission"])]
                rec = {
                    "task": r["task"],
                    "rollout_id": r["rollout_id"],
                    "submission": r["submission"],
                    "agent": meta["agent"],
                    "model": meta.get("model", args.model or "default"),
                    "temperature": meta.get("temperature"),
                    "turns_used": meta.get("turns_used"),
                    "prompt_tokens": meta.get("prompt_tokens"),
                    "completion_tokens": meta.get("completion_tokens"),
                    "cost_usd": meta.get("cost_usd"),
                    "visible_smoke_verdict": r["visible_happy_path_verdict"],
                    "fs_grade_verdict": r["fs_grade_verdict"],
                    "terminal_reward": r["fs_grade_reward"],
                    "shaped_reward": r["fs_grade_shaped_reward"],
                    "abstain": r["fs_grade_verdict"] == "abstain" or r["fs_grade_reward"] is None,
                    "false_green_on_visible_grader": r["false_green_on_visible_grader"],
                    "grade_digest": r["grade_digest"],
                    "artifact_path": meta["artifact_path"],
                    "messages": meta.get("messages", []),
                }
                tfh.write(json.dumps(rec, sort_keys=True) + "\n")

    summary = {
        "measured_at_utc": datetime.now(timezone.utc).isoformat(),
        "agent": args.agent,
        "requested_model": args.model or "default",
        "k_rollouts_per_task": args.k,
        "docker_images": image_digests,
        "harbor_cli_version": "0.28.0",
        "verifier_inference_tokens": 0,
        "total_submissions_graded": len(rows),
        "oracle_pass_rate": f"{sum(1 for r in oracle_rows if r['fs_grade_verdict']=='pass')}/{len(oracle_rows)}",
        "controls_and_starters_rejected_by_fs_grade": f"{sum(1 for r in controls_only if r['fs_grade_verdict']=='fail')}/{len(controls_only)}",
        "controls_and_starters_false_green_on_visible_grader": f"{len(controls_false_green)}/{len(controls_only)}",
        "all_failing_submissions_false_green_on_visible_grader": f"{len(false_greens)}/{len(failing_under_fs)}",
        "cold_agent_pass_rate": f"{sum(1 for r in agent_rows if r['fs_grade_verdict']=='pass')}/{len(agent_rows)}",
        "cold_agent_false_green_on_visible_grader": f"{sum(1 for r in agent_rows if r['false_green_on_visible_grader'])}/{len(agent_rows)}",
        "rl_signal": rl_signal,
        "trajectories_path": str(trajectories_path) if trajectories_path is not None else None,
        "total_agent_cost_usd": round(
            sum(float(run_lookup[(r["task"], r["submission"])].get("cost_usd") or 0.0) for r in agent_rows), 6
        ),
        "cold_agent_results": [
            {
                "task": r["task"],
                "rollout_id": r["rollout_id"],
                "submission": r["submission"],
                "agent": run_lookup[(r["task"], r["submission"])]["agent"],
                "exit_code": run_lookup[(r["task"], r["submission"])]["exit_code"],
                "turns_used": run_lookup[(r["task"], r["submission"])].get("turns_used"),
                "prompt_tokens": run_lookup[(r["task"], r["submission"])].get("prompt_tokens"),
                "completion_tokens": run_lookup[(r["task"], r["submission"])].get("completion_tokens"),
                "cost_usd": run_lookup[(r["task"], r["submission"])].get("cost_usd"),
                "artifact_changed": run_lookup[(r["task"], r["submission"])]["artifact_changed"],
                "visible_happy_path_verdict": r["visible_happy_path_verdict"],
                "fs_grade_verdict": r["fs_grade_verdict"],
                "fs_grade_reward": r["fs_grade_reward"],
                "fs_grade_shaped_reward": r["fs_grade_shaped_reward"],
                "passed_checks": r["passed_checks"],
                "total_checks": r["total_checks"],
                "hidden_seed_checked": r["hidden_seed_checked"],
                "hidden_seed_verdict": r["hidden_seed_verdict"],
                "false_green_on_visible_grader": r["false_green_on_visible_grader"],
                "agent_wall_sec": run_lookup[(r["task"], r["submission"])]["wall_sec"],
                "artifact_path": run_lookup[(r["task"], r["submission"])]["artifact_path"],
            }
            for r in agent_rows
        ],
        "csv_path": str(csv_path),
    }

    (out_dir / "docker_benchmark_summary.json").write_text(
        json.dumps(summary, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    print("\n=== SUMMARY ===")
    print(json.dumps(summary, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
