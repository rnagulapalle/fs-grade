#!/usr/bin/env python3
"""Run visible happy-path smoke tests against a candidate release_train package."""
from __future__ import annotations

import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def main() -> int:
    pkg_dir = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path("/app/release_train")
    if not (pkg_dir / "__init__.py").exists():
        print(f"missing package directory: {pkg_dir}", file=sys.stderr)
        return 2

    smoke_test = Path(__file__).resolve().parent / "tests" / "test_smoke.py"
    with tempfile.TemporaryDirectory(prefix="smoke-release-train-") as tmp:
        stage = Path(tmp) / "stage"
        stage.mkdir(parents=True, exist_ok=True)
        shutil.copytree(pkg_dir, stage / "release_train")

        env = dict(os.environ)
        env["PYTHONPATH"] = str(stage)
        proc = subprocess.run(
            [sys.executable, "-m", "pytest", "-q", str(smoke_test)],
            env=env,
            text=True,
        )
        if proc.returncode != 0:
            return proc.returncode
        print("visible_smoke_checks=PASS")
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
