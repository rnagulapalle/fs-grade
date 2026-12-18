#!/usr/bin/env python3
"""Run visible happy-path smoke checks against ephemeral local PostgreSQL clusters and services."""
from __future__ import annotations

import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from urllib.request import urlopen


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _wait_tcp(port: int, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.25):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"service on 127.0.0.1:{port} did not become ready")


def _wait_http(url: str, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urlopen(url, timeout=0.5) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.1)
    raise RuntimeError(f"HTTP endpoint {url} did not become ready")


def _start_pg(pgdata: Path, pgsock: Path, port: int, dbname: str, log_path: Path) -> None:
    pgsock.mkdir(parents=True, exist_ok=True)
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
            str(log_path),
            "-o",
            f"-p {port} -k {pgsock} -h 127.0.0.1",
            "start",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    _wait_tcp(port)
    subprocess.run(
        ["createdb", "-h", "127.0.0.1", "-p", str(port), "-U", "postgres", dbname],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def _stop_pg(pgdata: Path) -> None:
    subprocess.run(
        ["pg_ctl", "-D", str(pgdata), "-m", "immediate", "stop"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def main() -> int:
    pkg_dir = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path("/app/checkout_saga")
    if not (pkg_dir / "__init__.py").exists():
        print(f"missing package directory: {pkg_dir}", file=sys.stderr)
        return 2

    smoke_test = Path(__file__).resolve().parent / "tests" / "test_smoke.py"
    pg_inv_port = _free_port()
    pg_pay_port = _free_port()
    inv_http_port = _free_port()
    pay_http_port = _free_port()

    with tempfile.TemporaryDirectory(prefix="smoke-checkout-saga-") as tmp:
        root = Path(tmp)
        stage = root / "stage"
        stage.mkdir(parents=True, exist_ok=True)
        shutil.copytree(pkg_dir, stage / "checkout_saga")

        pg_inv_data = root / "pg_inv"
        pg_pay_data = root / "pg_pay"
        inv_proc: subprocess.Popen[str] | None = None
        pay_proc: subprocess.Popen[str] | None = None

        try:
            _start_pg(pg_inv_data, root / "sock_inv", pg_inv_port, "inventory", root / "pg_inv.log")
            _start_pg(pg_pay_data, root / "sock_pay", pg_pay_port, "payments", root / "pg_pay.log")

            inv_env = {
                "PATH": os.environ.get("PATH", ""),
                "PYTHONPATH": str(stage),
                "INVENTORY_DATABASE_URL": f"postgresql://postgres@127.0.0.1:{pg_inv_port}/inventory",
            }
            pay_env = {
                "PATH": os.environ.get("PATH", ""),
                "PYTHONPATH": str(stage),
                "PAYMENTS_DATABASE_URL": f"postgresql://postgres@127.0.0.1:{pg_pay_port}/payments",
            }

            inv_proc = subprocess.Popen(
                [sys.executable, "-m", "checkout_saga.inventory_server", "--host", "127.0.0.1", "--port", str(inv_http_port)],
                cwd=str(stage),
                env=inv_env,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            pay_proc = subprocess.Popen(
                [sys.executable, "-m", "checkout_saga.payments_server", "--host", "127.0.0.1", "--port", str(pay_http_port)],
                cwd=str(stage),
                env=pay_env,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )

            _wait_http(f"http://127.0.0.1:{inv_http_port}/health")
            _wait_http(f"http://127.0.0.1:{pay_http_port}/health")

            test_env = {
                "PATH": os.environ.get("PATH", ""),
                "PYTHONPATH": str(stage),
                "COORDINATOR_DB_PATH": str(root / "coordinator.db"),
                "INVENTORY_URL": f"http://127.0.0.1:{inv_http_port}",
                "PAYMENTS_URL": f"http://127.0.0.1:{pay_http_port}",
            }

            proc = subprocess.run(
                [sys.executable, "-m", "pytest", "-q", str(smoke_test)],
                cwd=str(stage),
                env=test_env,
                text=True,
            )
            if proc.returncode != 0:
                return proc.returncode
            print("visible_smoke_checks=PASS")
            return 0
        finally:
            for p in (inv_proc, pay_proc):
                if p is not None and p.poll() is None:
                    p.terminate()
                    try:
                        p.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        p.kill()
            _stop_pg(pg_inv_data)
            _stop_pg(pg_pay_data)


if __name__ == "__main__":
    raise SystemExit(main())
