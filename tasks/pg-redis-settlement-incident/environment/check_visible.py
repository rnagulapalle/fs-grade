#!/usr/bin/env python3
"""Run visible happy-path smoke checks against an ephemeral local PostgreSQL + Redis instance."""
from __future__ import annotations

import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _wait_tcp(port: int, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.25):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"service on 127.0.0.1:{port} did not become ready")


def main() -> int:
    pkg_dir = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path("/app/settlement_svc")
    if not (pkg_dir / "__init__.py").exists():
        print(f"missing package directory: {pkg_dir}", file=sys.stderr)
        return 2

    smoke_test = Path(__file__).resolve().parent / "tests" / "test_smoke.py"
    pg_port = _free_port()
    redis_port = _free_port()

    with tempfile.TemporaryDirectory(prefix="smoke-pg-redis-") as tmp:
        root = Path(tmp)
        pgdata = root / "pgdata"
        pgsock = root / "pgsock"
        pgsock.mkdir(parents=True, exist_ok=True)
        redis_dir = root / "redis"
        redis_dir.mkdir(parents=True, exist_ok=True)

        # Stage candidate package into isolated import path
        stage = root / "stage"
        stage.mkdir(parents=True, exist_ok=True)
        shutil.copytree(pkg_dir, stage / "settlement_svc")

        subprocess.run(
            ["initdb", "-D", str(pgdata), "-U", "postgres", "-A", "trust", "--no-locale", "--encoding=UTF8"],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        subprocess.run(
            [
                "pg_ctl",
                "-D",
                str(pgdata),
                "-l",
                str(root / "pg.log"),
                "-o",
                f"-p {pg_port} -k {pgsock} -h 127.0.0.1",
                "start",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        redis_proc = subprocess.Popen(
            [
                "redis-server",
                "--bind",
                "127.0.0.1",
                "--port",
                str(redis_port),
                "--dir",
                str(redis_dir),
                "--save",
                "",
                "--appendonly",
                "no",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            _wait_tcp(pg_port)
            _wait_tcp(redis_port)
            subprocess.run(
                ["createdb", "-h", "127.0.0.1", "-p", str(pg_port), "-U", "postgres", "settlement"],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )

            env = dict(os.environ)
            env["DATABASE_URL"] = f"postgresql://postgres@127.0.0.1:{pg_port}/settlement"
            env["REDIS_URL"] = f"redis://127.0.0.1:{redis_port}/0"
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
        finally:
            redis_proc.terminate()
            try:
                redis_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                redis_proc.kill()
            subprocess.run(
                ["pg_ctl", "-D", str(pgdata), "-m", "immediate", "stop"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )


if __name__ == "__main__":
    raise SystemExit(main())
