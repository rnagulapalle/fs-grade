#!/usr/bin/env python3
"""Run visible smoke tests against a candidate migrator package."""
from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys


def main() -> int:
    pkg = Path(sys.argv[1] if len(sys.argv) > 1 else "/app/migrator").resolve()
    tests = Path("/app/tests/test_smoke.py")
    if not tests.is_file():
        # Local checkout
        tests = Path(__file__).resolve().parent / "tests" / "test_smoke.py"
    env = os.environ.copy()
    env["PYTHONPATH"] = str(pkg.parent)
    # Point smoke helper at the candidate package by staging under a temp name if needed.
    proc = subprocess.run(
        [sys.executable, "-m", "pytest", "-q", str(tests)],
        cwd=str(pkg.parent),
        env=env,
    )
    if proc.returncode == 0:
        print("visible_smoke_checks=PASS")
    else:
        print("visible_smoke_checks=FAIL")
    return proc.returncode


if __name__ == "__main__":
    raise SystemExit(main())
