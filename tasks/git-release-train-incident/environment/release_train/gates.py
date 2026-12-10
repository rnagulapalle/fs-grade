"""Release verification gates."""
from __future__ import annotations

from pathlib import Path
import subprocess
import sys


class GateFailed(RuntimeError):
    """Raised when repository verification fails."""


def run_verify_gate(repo_dir: Path) -> None:
    verify_script = repo_dir / "verify.py"
    if not verify_script.exists():
        return
    proc = subprocess.run(
        [sys.executable, str(verify_script)],
        cwd=repo_dir,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        raise GateFailed(f"verify.py failed (rc={proc.returncode}): {proc.stdout} {proc.stderr}".strip())
