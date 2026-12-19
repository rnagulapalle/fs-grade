"""Subprocess-isolated code extraction and deterministic fs-grade evaluation."""
from __future__ import annotations

import contextlib
import io
import json
from pathlib import Path
import re
import subprocess
import sys
from typing import Any

from .families import ParametricTaskSpec, evaluate_namespace

_FENCE_RE = re.compile(r"```(?:python|py)?\s*\n(.*?)```", re.DOTALL | re.IGNORECASE)
_RESULT_SENTINEL = "__FS_GRADE_RESULT_JSON__:"


def extract_python_code(reply: str) -> str:
    """Extract candidate Python code from a model reply (prefers last fenced block)."""
    if not reply:
        return ""
    blocks = _FENCE_RE.findall(reply)
    if blocks:
        # Prefer the longest/last code block with at least one `def `
        def_blocks = [b for b in blocks if "def " in b]
        return (def_blocks[-1] if def_blocks else blocks[-1]).strip()
    if "def " in reply:
        return reply.strip()
    return ""


def evaluate_code_inprocess(
    code: str,
    spec: ParametricTaskSpec,
    *,
    missing_evidence: bool = False,
) -> dict[str, Any]:
    """Execute candidate code in a fresh namespace with stdout/stderr captured and grade with fs-grade."""
    ns: dict[str, Any] = {"__name__": "candidate_module"}
    exec_error: str | None = None
    captured_out = io.StringIO()
    captured_err = io.StringIO()
    with contextlib.redirect_stdout(captured_out), contextlib.redirect_stderr(captured_err):
        if code.strip():
            try:
                compiled = compile(code, f"<{spec.task_id}>", "exec")
                exec(compiled, ns, ns)
            except Exception as exc:
                exec_error = f"{type(exc).__name__}: {exc}"
        else:
            exec_error = "empty_code"

        vis_ok, grade_res = evaluate_namespace(ns, spec, missing_evidence=missing_evidence)
    return {
        "visible_smoke_pass": bool(vis_ok),
        "exec_error": exec_error,
        "grade": grade_res.to_dict(),
    }


_WORKER_SCRIPT = r"""
import contextlib, io, json, sys, types

req = json.loads(sys.stdin.read())
pkg_dir = req["pkg_dir"]
pkg = types.ModuleType("fs_grade_stateful_faults")
pkg.__path__ = [pkg_dir]
sys.modules["fs_grade_stateful_faults"] = pkg

from fs_grade_stateful_faults.families import generate_dataset
from fs_grade_stateful_faults.evaluator import evaluate_code_inprocess, _RESULT_SENTINEL

seed_idx = int(req["seed_idx"])
code = str(req["code"])
missing_evidence = bool(req.get("missing_evidence", False))

tasks = generate_dataset(num_train=64, num_eval=24)
spec = tasks[seed_idx]
with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
    out = evaluate_code_inprocess(code, spec, missing_evidence=missing_evidence)
sys.stdout.write("\n" + _RESULT_SENTINEL + json.dumps(out) + "\n")
sys.stdout.flush()
"""


def _parse_worker_stdout(stdout: str) -> dict[str, Any] | None:
    """Extract the sentinel-framed JSON payload even if candidate code wrote to fd 1."""
    if not stdout:
        return None
    idx = stdout.rfind(_RESULT_SENTINEL)
    if idx != -1:
        payload = stdout[idx + len(_RESULT_SENTINEL):].strip().splitlines()[0]
        return json.loads(payload)
    stripped = stdout.strip()
    if stripped.startswith("{"):
        return json.loads(stripped)
    return None


def evaluate_code_isolated(
    code: str,
    spec: ParametricTaskSpec,
    *,
    timeout_sec: float = 10.0,
    missing_evidence: bool = False,
) -> dict[str, Any]:
    """Grade candidate code inside a bounded-timeout stdlib-only subprocess so bad RL rollouts cannot hang."""
    pkg_dir = str(Path(__file__).resolve().parent)
    pkg_parent = str(Path(__file__).resolve().parents[1])
    payload = json.dumps(
        {
            "pkg_dir": pkg_dir,
            "seed_idx": spec.seed_idx,
            "code": code,
            "missing_evidence": missing_evidence,
        }
    )
    env_vars = {"PYTHONPATH": pkg_parent, "PATH": "/usr/bin:/bin:/usr/local/bin"}
    try:
        proc = subprocess.run(
            [sys.executable, "-c", _WORKER_SCRIPT],
            input=payload,
            capture_output=True,
            text=True,
            timeout=timeout_sec,
            env=env_vars,
        )
        if proc.returncode != 0:
            return evaluate_code_inprocess("", spec, missing_evidence=missing_evidence)
        parsed = _parse_worker_stdout(proc.stdout)
        if parsed is None:
            return evaluate_code_inprocess("", spec, missing_evidence=missing_evidence)
        return parsed
    except (subprocess.TimeoutExpired, json.JSONDecodeError):
        res = evaluate_code_inprocess("", spec, missing_evidence=missing_evidence)
        res["exec_error"] = f"timeout_or_parse>{timeout_sec}s"
        return res
