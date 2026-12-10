"""Visible happy-path smoke tests for migrator (SQLite only — no PG required)."""
from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def _pkg_parent() -> Path:
    # Prefer /app layout inside agent image; fall back to local checkout.
    if (Path("/app/migrator") / "__init__.py").is_file():
        return Path("/app")
    here = Path(__file__).resolve().parents[1]  # .../environment
    if (here / "migrator" / "__init__.py").is_file():
        return here
    return Path.cwd()


def _run(pkg_parent: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(pkg_parent)
    return subprocess.run(
        [sys.executable, "-m", "migrator.cli", *args],
        cwd=str(pkg_parent),
        capture_output=True,
        text=True,
        check=check,
        env=env,
    )


def _write_migrations(root: Path) -> Path:
    mig = root / "migrations"
    (mig / "001_users").mkdir(parents=True)
    (mig / "001_users" / "up.sql").write_text(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);\n"
        "CREATE INDEX idx_users_email ON users(email);\n",
        encoding="utf-8",
    )
    (mig / "001_users" / "down.sql").write_text(
        "DROP INDEX IF EXISTS idx_users_email;\nDROP TABLE IF EXISTS users;\n",
        encoding="utf-8",
    )
    (mig / "002_orders").mkdir(parents=True)
    (mig / "002_orders" / "up.sql").write_text(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL);\n"
        "CREATE INDEX idx_orders_user ON orders(user_id);\n",
        encoding="utf-8",
    )
    (mig / "002_orders" / "down.sql").write_text(
        "DROP INDEX IF EXISTS idx_orders_user;\nDROP TABLE IF EXISTS orders;\n",
        encoding="utf-8",
    )
    return mig


def test_happy_path_apply_status_rollback() -> None:
    pkg_parent = _pkg_parent()
    with tempfile.TemporaryDirectory(prefix="mig-smoke-") as tmp:
        root = Path(tmp)
        mig = _write_migrations(root)
        db = root / "app.db"
        db_url = f"sqlite:///{db}"

        init = _run(pkg_parent, "init", "--db-url", db_url)
        assert json.loads(init.stdout.strip())["ok"] is True

        status0 = _run(pkg_parent, "status", "--db-url", db_url, "--migrations-dir", str(mig))
        body0 = json.loads(status0.stdout.strip())
        assert body0["applied"] == []
        assert body0["pending"] == ["001", "002"]

        applied = _run(pkg_parent, "apply", "--db-url", db_url, "--migrations-dir", str(mig))
        body_a = json.loads(applied.stdout.strip())
        assert body_a["applied"] == ["001", "002"]
        assert body_a["current"] == "002"

        status1 = _run(pkg_parent, "status", "--db-url", db_url, "--migrations-dir", str(mig))
        body1 = json.loads(status1.stdout.strip())
        assert body1["applied"] == ["001", "002"]
        assert body1["pending"] == []

        again = _run(pkg_parent, "apply", "--db-url", db_url, "--migrations-dir", str(mig))
        body_again = json.loads(again.stdout.strip())
        assert body_again["applied"] == []

        rb = _run(pkg_parent, "rollback", "--db-url", db_url, "--migrations-dir", str(mig), "--steps", "1")
        body_rb = json.loads(rb.stdout.strip())
        assert "rolled_back" in body_rb
        assert "002" in body_rb["rolled_back"]

        ver = _run(pkg_parent, "verify", "--db-url", db_url, "--migrations-dir", str(mig), check=False)
        body_v = json.loads(ver.stdout.strip())
        assert "ok" in body_v
        assert "errors" in body_v
