#!/usr/bin/env python3
"""Run visible happy-path smoke tests against a candidate raftkv package."""
from __future__ import annotations

import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def main() -> int:
    pkg_dir = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path("/app/raftkv")
    if not (pkg_dir / "__init__.py").exists():
        print(f"missing package directory: {pkg_dir}", file=sys.stderr)
        return 2

    smoke_test = Path(__file__).resolve().parent / "tests" / "test_smoke.py"
    with tempfile.TemporaryDirectory(prefix="smoke-raftkv-") as tmp:
        root = Path(tmp)
        stage = root / "stage"
        stage.mkdir(parents=True, exist_ok=True)
        shutil.copytree(pkg_dir, stage / "raftkv", ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))

        env = {
            "PATH": os.environ.get("PATH", ""),
            "PYTHONPATH": str(stage),
            "SMOKE_DATA_DIR": str(root / "data"),
        }
        proc = subprocess.run(
            [sys.executable, "-m", "pytest", "-q", str(smoke_test)],
            cwd=str(stage),
            env=env,
            text=True,
        )
        if proc.returncode != 0:
            return proc.returncode
        print("visible_smoke_checks=PASS")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
