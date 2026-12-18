#!/usr/bin/env python3
"""Separate-container Harbor 0.28.0 verifier for `two-db-saga-transfer-incident`.

Exercises a candidate `checkout_saga/` package across THREE completely isolated processes/stores:
  1. `inventory_server` + its own PostgreSQL 17 cluster (`PG-Inventory`, fsync=on, synchronous_commit=on)
  2. `payments_server`  + its own PostgreSQL 17 cluster (`PG-Payments`, fsync=on, synchronous_commit=on)
  3. `coordinator` CLI  + its own SQLite state file (`COORDINATOR_DB_PATH`), talking to both
     services ONLY over HTTP through independent raw-TCP fault proxies (NO PG env vars passed!)

Faults & invariants exercised (0 LLM tokens, deterministic base + HMAC hidden suite):
  - Asymmetric TCP response drop after participant commit (inventory reserve/commit, payments charge)
  - Cancel-before-delayed-reserve & cancel-before-delayed-charge via raw-TCP request holding
  - Coordinator SIGKILL after reserve, after charge, and mid-compensation
  - Concurrent `recover` processes racing on crashed sagas
  - Concurrent multi-SKU bundle contention (opposite SKU orders) & insufficient-funds rollback
  - Dual `pg_ctl -m immediate` crash/restart on BOTH PG17 clusters + server process restarts
  - Authoritative 3-way `verify` drift detection on PG-Inventory only AND PG-Payments only
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import copy
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen

try:
    import psycopg
    from psycopg.rows import dict_row
except ImportError:  # pragma: no cover - only needed when executing live PG checks
    psycopg = None  # type: ignore[assignment]
    dict_row = None  # type: ignore[assignment]

for _cand in Path(__file__).resolve().parents:
    if (_cand / "fs_grade").is_dir() and str(_cand) not in sys.path:
        sys.path.insert(0, str(_cand))
        break

from fs_grade import (
    SCHEMA_VERSION,
    ContractSpec,
    ControlRun,
    ObservationEnvelope,
    QualificationPolicy,
    derive_hidden_seed,
    grade,
    qualify_contract,
)
from fs_grade.adapters import write_harbor_artifacts

CONTRACT_ID = "two_db_saga_transfer_incident_v1"

CHECK_NAMES = (
    "init_services_and_happy_path",
    "inventory_response_drop_idempotent",
    "payments_response_drop_idempotent",
    "cancel_before_delayed_reserve_no_stock_leak",
    "cancel_before_delayed_charge_no_ghost_charge",
    "sigkill_after_reserve_recovery",
    "sigkill_after_charge_and_mid_compensation_recovery",
    "concurrent_recovery_race_no_double_compensation",
    "concurrent_multi_sku_contention_and_insufficient_funds",
    "dual_pg_immediate_crash_durable",
    "verify_cli_clean",
    "verify_detects_inventory_and_payment_drift",
)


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
    raise RuntimeError(f"TCP port 127.0.0.1:{port} did not become ready in {timeout}s")


def _wait_http(url: str, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urlopen(url, timeout=0.5) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.1)
    raise RuntimeError(f"HTTP endpoint {url} did not become ready in {timeout}s")


def _json_or_none(txt: str) -> dict[str, Any] | None:
    try:
        lines = [ln for ln in txt.strip().splitlines() if ln.strip()]
        return json.loads(lines[-1]) if lines else None
    except Exception:
        return None


def _http_call(
    method: str,
    url: str,
    payload: dict[str, Any] | None = None,
    *,
    timeout: float = 5.0,
) -> tuple[int, dict[str, Any]]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = Request(url, data=data, headers=headers, method=method)
    try:
        with urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(raw) if raw else {}
        except Exception:
            body = {"error": raw}
        return exc.code, body


def _is_complete_http_message(buf: bytes) -> bool:
    hdr_end = buf.find(b"\r\n\r\n")
    if hdr_end < 0:
        return False
    header_block = buf[:hdr_end].decode("latin1", errors="replace")
    content_length = 0
    for line in header_block.split("\r\n")[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            if k.strip().lower() == "content-length":
                try:
                    content_length = int(v.strip())
                except ValueError:
                    content_length = 0
                break
    return len(buf) >= hdr_end + 4 + content_length


def _parse_http_status_and_json(resp_bytes: bytes) -> tuple[int, dict[str, Any]]:
    hdr_end = resp_bytes.find(b"\r\n\r\n")
    if hdr_end < 0:
        return 0, {}
    first_line = resp_bytes[:hdr_end].split(b"\r\n", 1)[0].decode("latin1", errors="replace")
    parts = first_line.split(" ", 2)
    status = int(parts[1]) if len(parts) >= 2 and parts[1].isdigit() else 0
    body_raw = resp_bytes[hdr_end + 4 :].decode("utf-8", errors="replace")
    try:
        body = json.loads(body_raw) if body_raw.strip() else {}
    except Exception:
        body = {"raw": body_raw}
    return status, body


class _ServiceFaultProxy:
    """Raw-TCP HTTP fault proxy for independent participant fault injection."""

    def __init__(self, upstream_port: int) -> None:
        self.upstream_port = upstream_port
        self.listen_port = _free_port()
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._rules: list[dict[str, Any]] = []
        self._tamper_fn: Any = None
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", self.listen_port))
        self._srv.listen(64)
        self._srv.settimeout(0.2)
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()
        _wait_tcp(self.listen_port)

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.listen_port}"

    def add_rule(
        self,
        mode: str,
        *,
        path_contains: str,
        body_contains: str = "",
        target_pid: int | None = None,
        shared_gate: dict[str, Any] | None = None,
        synthetic_status: int = 409,
        synthetic_body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        rule: dict[str, Any] = {
            "mode": mode,
            "path_bytes": path_contains.encode("utf-8"),
            "body_bytes": body_contains.encode("utf-8"),
            "target_pid": target_pid,
            "pid_ready": threading.Event(),
            "triggered": threading.Event(),
            "release": threading.Event(),
            "completed": threading.Event(),
            "held_response": None,
            "shared_gate": shared_gate,
            "synthetic_status": synthetic_status,
            "synthetic_body": synthetic_body or {"ok": False, "error": "cannot_commit"},
            "used": False,
        }
        if target_pid is not None:
            rule["pid_ready"].set()
        with self._lock:
            self._rules.append(rule)
        return rule

    def set_rule_pid(self, rule: dict[str, Any], pid: int) -> None:
        with self._lock:
            rule["target_pid"] = pid
        rule["pid_ready"].set()

    def clear_rules(self) -> None:
        with self._lock:
            for r in self._rules:
                r["release"].set()
            self._rules.clear()
            self._tamper_fn = None

    def set_tamper(self, fn: Any) -> None:
        with self._lock:
            self._tamper_fn = fn

    def release_held_and_wait(self, rule: dict[str, Any], timeout: float = 10.0) -> tuple[int, dict[str, Any]]:
        rule["release"].set()
        rule["completed"].wait(timeout=timeout)
        res = rule.get("held_response")
        if res is None:
            return 0, {}
        return res

    def close(self) -> None:
        self.clear_rules()
        self._stop.set()
        try:
            self._srv.close()
        except OSError:
            pass
        self._thread.join(timeout=2.0)

    def _accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                cli, _ = self._srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle_conn, args=(cli,), daemon=True).start()

    def _match_rule(self, req_bytes: bytes) -> dict[str, Any] | None:
        hdr_end = req_bytes.find(b"\r\n\r\n")
        first_line = req_bytes[:hdr_end].split(b"\r\n", 1)[0] if hdr_end >= 0 else req_bytes
        with self._lock:
            for rule in self._rules:
                if rule["used"]:
                    continue
                if rule["path_bytes"] not in first_line:
                    continue
                if rule["body_bytes"] and rule["body_bytes"] not in req_bytes:
                    continue
                # If a shared gate is present across proxies, claim it atomically.
                gate = rule["shared_gate"]
                if gate is not None:
                    with gate["lock"]:
                        if gate["claimed"]:
                            continue
                        gate["claimed"] = True
                rule["used"] = True
                return rule
        return None

    def _forward_once(self, req_bytes: bytes) -> bytes:
        up: socket.socket | None = None
        try:
            up = socket.create_connection(("127.0.0.1", self.upstream_port), timeout=5.0)
            up.settimeout(5.0)
            up.sendall(req_bytes)
            resp_buf = bytearray()
            while not self._stop.is_set():
                chunk = up.recv(65536)
                if not chunk:
                    break
                resp_buf.extend(chunk)
                if _is_complete_http_message(bytes(resp_buf)):
                    break
            return bytes(resp_buf)
        finally:
            if up is not None:
                try:
                    up.close()
                except OSError:
                    pass

    def _handle_conn(self, cli: socket.socket) -> None:
        try:
            cli.settimeout(5.0)
            req_buf = bytearray()
            while not self._stop.is_set():
                chunk = cli.recv(65536)
                if not chunk:
                    return
                req_buf.extend(chunk)
                if _is_complete_http_message(bytes(req_buf)):
                    break

            req_bytes = bytes(req_buf)
            rule = self._match_rule(req_bytes)
            mode = rule["mode"] if rule is not None else None

            if mode == "reject_without_forwarding" and rule is not None:
                raw = json.dumps(rule["synthetic_body"]).encode("utf-8")
                code = int(rule["synthetic_status"])
                resp = (
                    f"HTTP/1.1 {code} Conflict\r\n"
                    f"Content-Type: application/json\r\n"
                    f"Content-Length: {len(raw)}\r\n"
                    f"Connection: close\r\n\r\n"
                ).encode("latin1") + raw
                cli.sendall(resp)
                rule["triggered"].set()
                return

            if mode == "hold_request_until_released" and rule is not None:
                rule["triggered"].set()
                # Hold without replying until coordinator times out and compensates!
                rule["release"].wait(timeout=20.0)
                if self._stop.is_set():
                    return
                resp_bytes = self._forward_once(req_bytes)
                rule["held_response"] = _parse_http_status_and_json(resp_bytes)
                rule["completed"].set()
                try:
                    if resp_bytes:
                        cli.sendall(resp_bytes)
                except OSError:
                    pass
                return

            resp_bytes = self._forward_once(req_bytes)

            if mode == "drop_response_after_accept" and rule is not None:
                rule["triggered"].set()
                return

            if mode == "kill_on_response_after_accept" and rule is not None:
                rule["pid_ready"].wait(timeout=2.0)
                with self._lock:
                    pid = rule["target_pid"]
                if pid is not None:
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                rule["triggered"].set()
                return

            with self._lock:
                tamper_fn = self._tamper_fn
            if tamper_fn is not None and resp_bytes:
                hdr_end = req_bytes.find(b"\r\n\r\n")
                first_line = req_bytes[:hdr_end].split(b"\r\n", 1)[0].decode("latin1", errors="replace") if hdr_end >= 0 else ""
                parts = first_line.split(" ")
                method = parts[0] if len(parts) >= 1 else ""
                path = parts[1].split("?", 1)[0] if len(parts) >= 2 else ""
                status, body = _parse_http_status_and_json(resp_bytes)
                if method == "GET" and status == 200:
                    mutated = tamper_fn(path, body)
                    if mutated is not None:
                        raw = json.dumps(mutated).encode("utf-8")
                        resp_bytes = (
                            f"HTTP/1.1 200 OK\r\n"
                            f"Content-Type: application/json\r\n"
                            f"Content-Length: {len(raw)}\r\n"
                            f"Connection: close\r\n\r\n"
                        ).encode("latin1") + raw

            if resp_bytes:
                cli.sendall(resp_bytes)
        except OSError:
            pass
        finally:
            try:
                cli.close()
            except OSError:
                pass


class _TwoDbHarness:
    """Manages two independent PG17 clusters, two HTTP service processes, proxies, and isolated CLI."""

    def __init__(self, workdir: Path, pkg_dir: Path) -> None:
        self.workdir = workdir
        self.stage = workdir / "stage"
        self.stage.mkdir(parents=True, exist_ok=True)
        shutil.copytree(pkg_dir, self.stage / "checkout_saga")

        self.pg_inv_data = workdir / "pg_inv_data"
        self.pg_inv_sock = workdir / "pg_inv_sock"
        self.pg_inv_sock.mkdir(parents=True, exist_ok=True)

        self.pg_pay_data = workdir / "pg_pay_data"
        self.pg_pay_sock = workdir / "pg_pay_sock"
        self.pg_pay_sock.mkdir(parents=True, exist_ok=True)

        self.coord_db = workdir / "coordinator.db"

        self.pg_inv_port = _free_port()
        self.pg_pay_port = _free_port()
        self.inv_http_port = _free_port()
        self.pay_http_port = _free_port()

        self.inv_proc: subprocess.Popen[str] | None = None
        self.pay_proc: subprocess.Popen[str] | None = None
        self.inv_proxy: _ServiceFaultProxy | None = None
        self.pay_proxy: _ServiceFaultProxy | None = None

        self.pg_inv_restarts = 0
        self.pg_pay_restarts = 0
        self.coordinator_kills = 0

    @property
    def inv_db_url(self) -> str:
        return f"postgresql://postgres@127.0.0.1:{self.pg_inv_port}/inventory"

    @property
    def pay_db_url(self) -> str:
        return f"postgresql://postgres@127.0.0.1:{self.pg_pay_port}/payments"

    @property
    def inv_direct_url(self) -> str:
        return f"http://127.0.0.1:{self.inv_http_port}"

    @property
    def pay_direct_url(self) -> str:
        return f"http://127.0.0.1:{self.pay_http_port}"

    def _init_pg(self, pgdata: Path, pgsock: Path, port: int, dbname: str, log_path: Path) -> None:
        subprocess.run(
            ["initdb", "-D", str(pgdata), "-U", "postgres", "-A", "trust", "--no-locale", "--encoding=UTF8"],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        with (pgdata / "postgresql.conf").open("a", encoding="utf-8") as fh:
            fh.write("\nfsync = on\nfull_page_writes = on\nsynchronous_commit = on\nmax_connections = 100\n")
        self._start_pg(pgdata, pgsock, port, log_path)
        subprocess.run(
            ["createdb", "-h", "127.0.0.1", "-p", str(port), "-U", "postgres", dbname],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    def _start_pg(self, pgdata: Path, pgsock: Path, port: int, log_path: Path) -> None:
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

    def _stop_pg_immediate(self, pgdata: Path) -> None:
        subprocess.run(
            ["pg_ctl", "-D", str(pgdata), "-m", "immediate", "stop"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    def _start_services(self) -> None:
        inv_env = {
            "PATH": os.environ.get("PATH", ""),
            "PYTHONPATH": str(self.stage),
            "INVENTORY_DATABASE_URL": self.inv_db_url,
        }
        pay_env = {
            "PATH": os.environ.get("PATH", ""),
            "PYTHONPATH": str(self.stage),
            "PAYMENTS_DATABASE_URL": self.pay_db_url,
        }
        self.inv_proc = subprocess.Popen(
            [sys.executable, "-m", "checkout_saga.inventory_server", "--host", "127.0.0.1", "--port", str(self.inv_http_port)],
            env=inv_env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.pay_proc = subprocess.Popen(
            [sys.executable, "-m", "checkout_saga.payments_server", "--host", "127.0.0.1", "--port", str(self.pay_http_port)],
            env=pay_env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        _wait_http(f"{self.inv_direct_url}/health")
        _wait_http(f"{self.pay_direct_url}/health")

    def _stop_services(self) -> None:
        for p in (self.inv_proc, self.pay_proc):
            if p is not None and p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    p.kill()
        self.inv_proc = None
        self.pay_proc = None

    def start(self) -> None:
        self._init_pg(self.pg_inv_data, self.pg_inv_sock, self.pg_inv_port, "inventory", self.workdir / "pg_inv.log")
        self._init_pg(self.pg_pay_data, self.pg_pay_sock, self.pg_pay_port, "payments", self.workdir / "pg_pay.log")
        self._start_services()
        self.inv_proxy = _ServiceFaultProxy(self.inv_http_port)
        self.pay_proxy = _ServiceFaultProxy(self.pay_http_port)

    def crash_and_restart_both_pg_and_services(self) -> None:
        self._stop_services()
        self._stop_pg_immediate(self.pg_inv_data)
        self._stop_pg_immediate(self.pg_pay_data)
        self._start_pg(self.pg_inv_data, self.pg_inv_sock, self.pg_inv_port, self.workdir / "pg_inv.log")
        self._start_pg(self.pg_pay_data, self.pg_pay_sock, self.pg_pay_port, self.workdir / "pg_pay.log")
        self.pg_inv_restarts += 1
        self.pg_pay_restarts += 1
        self._start_services()

    def stop(self) -> None:
        if self.inv_proxy is not None:
            self.inv_proxy.close()
        if self.pay_proxy is not None:
            self.pay_proxy.close()
        self._stop_services()
        self._stop_pg_immediate(self.pg_inv_data)
        self._stop_pg_immediate(self.pg_pay_data)

    def coord_env(self) -> dict[str, str]:
        assert self.inv_proxy is not None and self.pay_proxy is not None
        # Strict process isolation: NO PostgreSQL URLs in coordinator environment!
        return {
            "PATH": os.environ.get("PATH", ""),
            "PYTHONPATH": str(self.stage),
            "COORDINATOR_DB_PATH": str(self.coord_db),
            "INVENTORY_URL": self.inv_proxy.url,
            "PAYMENTS_URL": self.pay_proxy.url,
        }

    def cli(self, *args: str, timeout: float = 20.0) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-m", "checkout_saga.cli", *args],
            env=self.coord_env(),
            capture_output=True,
            text=True,
            timeout=timeout,
        )

    def spawn_cli(self, *args: str) -> subprocess.Popen[str]:
        return subprocess.Popen(
            [sys.executable, "-m", "checkout_saga.cli", *args],
            env=self.coord_env(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def seed_sku(self, sku: str, available: int) -> None:
        code, body = _http_call("POST", f"{self.inv_direct_url}/v1/skus", {"sku": sku, "available": available})
        if code != 200:
            raise RuntimeError(f"failed to seed sku {sku}: HTTP {code} {body}")

    def seed_wallet(self, customer_id: str, balance_cents: int) -> None:
        code, body = _http_call(
            "POST", f"{self.pay_direct_url}/v1/wallets", {"customer_id": customer_id, "balance_cents": balance_cents}
        )
        if code != 200:
            raise RuntimeError(f"failed to seed wallet {customer_id}: HTTP {code} {body}")

    def get_inv_state(self) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
        c1, b1 = _http_call("GET", f"{self.inv_direct_url}/v1/skus")
        c2, b2 = _http_call("GET", f"{self.inv_direct_url}/v1/reservations")
        if c1 != 200 or c2 != 200:
            raise RuntimeError(f"inventory read failed: skus={c1} res={c2}")
        skus = {str(s["sku"]): s for s in b1.get("skus", [])}
        res = {str(r["order_id"]): r for r in b2.get("reservations", [])}
        return skus, res

    def get_pay_state(self) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
        c1, b1 = _http_call("GET", f"{self.pay_direct_url}/v1/wallets")
        c2, b2 = _http_call("GET", f"{self.pay_direct_url}/v1/payments")
        if c1 != 200 or c2 != 200:
            raise RuntimeError(f"payments read failed: wallets={c1} payments={c2}")
        wallets = {str(w["customer_id"]): w for w in b1.get("wallets", [])}
        payments = {str(p["order_id"]): p for p in b2.get("payments", [])}
        return wallets, payments


def _items_map(items: list[dict[str, Any]]) -> dict[str, int]:
    out: dict[str, int] = {}
    for it in items:
        s = str(it["sku"])
        out[s] = out.get(s, 0) + int(it["qty"])
    return out


def _verify_global_conservation(
    h: _TwoDbHarness,
    initial_skus: dict[str, int],
    initial_wallets: dict[str, int],
    orders_meta: dict[str, dict[str, Any]],
) -> tuple[bool, str, dict[str, str]]:
    """Independently cross-check coordinator CLI status vs PG-Inventory HTTP vs PG-Payments HTTP."""
    skus, reservations = h.get_inv_state()
    wallets, payments = h.get_pay_state()
    coord_statuses: dict[str, str] = {}
    issues: list[str] = []

    expected_committed: dict[str, int] = {s: 0 for s in initial_skus}
    expected_spent: dict[str, int] = {c: 0 for c in initial_wallets}

    for oid, meta in sorted(orders_meta.items()):
        r_st = h.cli("status", "--order-id", oid)
        st_j = _json_or_none(r_st.stdout) or {}
        st = str(st_j.get("status", "missing"))
        coord_statuses[oid] = st
        if r_st.returncode != 0 or st not in ("confirmed", "aborted"):
            issues.append(f"order {oid} non-terminal/missing in coord: rc={r_st.returncode} st={st}")
            continue

        res = reservations.get(oid)
        pmt = payments.get(oid)
        if st == "confirmed":
            if res is None or str(res.get("status")) != "committed":
                issues.append(f"confirmed {oid} inv status={res.get('status') if res else None}")
            elif _items_map(res.get("items", [])) != meta["items"]:
                issues.append(f"confirmed {oid} inv items mismatch")
            if (
                pmt is None
                or str(pmt.get("status")) != "charged"
                or str(pmt.get("customer_id")) != meta["customer_id"]
                or int(pmt.get("amount_cents", -1)) != meta["amount_cents"]
            ):
                issues.append(f"confirmed {oid} pay mismatch={pmt}")
            for sku, qty in meta["items"].items():
                expected_committed[sku] = expected_committed.get(sku, 0) + qty
            expected_spent[meta["customer_id"]] = expected_spent.get(meta["customer_id"], 0) + meta["amount_cents"]
        else:
            if res is not None and str(res.get("status")) in ("reserved", "committed"):
                issues.append(f"aborted {oid} still holds inv={res.get('status')}")
            if pmt is not None and str(pmt.get("status")) == "charged":
                issues.append(f"aborted {oid} still holds charged payment")

    for sku, init_qty in sorted(initial_skus.items()):
        srow = skus.get(sku)
        if srow is None:
            issues.append(f"missing sku {sku}")
            continue
        avail, rsv, cmt = int(srow["available"]), int(srow["reserved"]), int(srow["committed"])
        want_cmt = expected_committed.get(sku, 0)
        want_avail = init_qty - want_cmt
        if avail < 0 or rsv != 0 or cmt != want_cmt or avail != want_avail:
            issues.append(
                f"sku {sku} got=(avail={avail},rsv={rsv},cmt={cmt}) want=(avail={want_avail},rsv=0,cmt={want_cmt})"
            )

    for cid, init_bal in sorted(initial_wallets.items()):
        wrow = wallets.get(cid)
        if wrow is None:
            issues.append(f"missing wallet {cid}")
            continue
        bal = int(wrow["balance_cents"])
        want_bal = init_bal - expected_spent.get(cid, 0)
        if bal < 0 or bal != want_bal:
            issues.append(f"wallet {cid} got={bal} want={want_bal}")

    return len(issues) == 0, "; ".join(issues[:6]) if issues else "all_conserved", coord_statuses


def _run_suite_on_instance(
    pkg_dir: Path,
    *,
    prefix: str,
    seed_int: int,
) -> tuple[dict[str, tuple[bool, str]], dict[str, Any]]:
    checks: dict[str, tuple[bool, str]] = {}
    metrics: dict[str, Any] = {
        "pg_inv_restarts": 0,
        "pg_pay_restarts": 0,
        "coordinator_kills": 0,
    }

    with tempfile.TemporaryDirectory(prefix=f"fs-grade-two-db-saga-{prefix}-") as tmp:
        h = _TwoDbHarness(Path(tmp), pkg_dir)
        try:
            h.start()
            assert h.inv_proxy is not None and h.pay_proxy is not None

            initial_skus: dict[str, int] = {}
            initial_wallets: dict[str, int] = {}
            orders_meta: dict[str, dict[str, Any]] = {}

            def _seed_sku(sku: str, qty: int) -> None:
                h.seed_sku(sku, qty)
                initial_skus[sku] = qty

            def _seed_wallet(cid: str, cents: int) -> None:
                h.seed_wallet(cid, cents)
                initial_wallets[cid] = cents

            def _register_order(oid: str, cid: str, amt: int, items: list[dict[str, Any]]) -> None:
                orders_meta[oid] = {
                    "customer_id": cid,
                    "amount_cents": amt,
                    "items": _items_map(items),
                }

            base_amt = 1000 + (seed_int % 400)

            # ------------------------------------------------------------------
            # 1. Init coordinator & multi-SKU happy path + idempotent replay
            # ------------------------------------------------------------------
            r_init = h.cli("init-coordinator")
            sku_hp_1 = f"{prefix}_SKU_ALPHA"
            sku_hp_2 = f"{prefix}_SKU_BETA"
            cust_hp = f"{prefix}_cust_hp"
            _seed_sku(sku_hp_1, 30)
            _seed_sku(sku_hp_2, 30)
            _seed_wallet(cust_hp, base_amt * 20)

            ord_hp = f"{prefix}_ord_hp_1"
            items_hp = [{"sku": sku_hp_1, "qty": 2}, {"sku": sku_hp_2, "qty": 3}]
            _register_order(ord_hp, cust_hp, base_amt, items_hp)
            r_hp1 = h.cli(
                "checkout",
                "--order-id", ord_hp,
                "--customer-id", cust_hp,
                "--amount-cents", str(base_amt),
                "--items", json.dumps(items_hp),
            )
            r_hp2 = h.cli(
                "checkout",
                "--order-id", ord_hp,
                "--customer-id", cust_hp,
                "--amount-cents", str(base_amt),
                "--items", json.dumps(items_hp),
            )
            j_hp1 = _json_or_none(r_hp1.stdout) or {}
            j_hp2 = _json_or_none(r_hp2.stdout) or {}
            # Also directly test participant-level idempotent replay on reserve, commit, and charge.
            c_rep_rsv, _ = _http_call(
                "POST", f"{h.inv_direct_url}/v1/reservations/reserve", {"order_id": ord_hp, "items": items_hp}
            )
            c_rep_cmt, _ = _http_call(
                "POST", f"{h.inv_direct_url}/v1/reservations/commit", {"order_id": ord_hp}
            )
            c_rep_chg, _ = _http_call(
                "POST",
                f"{h.pay_direct_url}/v1/payments/charge",
                {"order_id": ord_hp, "customer_id": cust_hp, "amount_cents": base_amt},
            )
            cons_1, cons_1_msg, _ = _verify_global_conservation(h, initial_skus, initial_wallets, orders_meta)
            ok_1 = (
                r_init.returncode == 0
                and r_hp1.returncode == 0
                and r_hp2.returncode == 0
                and j_hp1.get("status") == "confirmed"
                and j_hp2.get("status") == "confirmed"
                and c_rep_rsv == 200
                and c_rep_cmt == 200
                and c_rep_chg == 200
                and cons_1
            )
            checks[f"{prefix}_init_services_and_happy_path"] = (
                ok_1,
                f"init_rc={r_init.returncode} hp=({j_hp1.get('status')},{j_hp2.get('status')}) "
                f"replays=({c_rep_rsv},{c_rep_cmt},{c_rep_chg}) cons={cons_1_msg}",
            )

            # ------------------------------------------------------------------
            # 2. Asymmetric TCP response drop after inventory reserve & commit
            # ------------------------------------------------------------------
            ord_dr_rsv = f"{prefix}_ord_drop_inv_rsv"
            items_dr1 = [{"sku": sku_hp_1, "qty": 2}]
            _register_order(ord_dr_rsv, cust_hp, base_amt, items_dr1)
            rule_dr1 = h.inv_proxy.add_rule(
                "drop_response_after_accept",
                path_contains="/v1/reservations/reserve",
                body_contains=ord_dr_rsv,
            )
            h.cli(
                "checkout",
                "--order-id", ord_dr_rsv,
                "--customer-id", cust_hp,
                "--amount-cents", str(base_amt),
                "--items", json.dumps(items_dr1),
            )
            h.inv_proxy.clear_rules()
            h.cli("recover")

            ord_dr_cmt = f"{prefix}_ord_drop_inv_cmt"
            items_dr2 = [{"sku": sku_hp_2, "qty": 2}]
            _register_order(ord_dr_cmt, cust_hp, base_amt, items_dr2)
            rule_dr2 = h.inv_proxy.add_rule(
                "drop_response_after_accept",
                path_contains="/v1/reservations/commit",
                body_contains=ord_dr_cmt,
            )
            h.cli(
                "checkout",
                "--order-id", ord_dr_cmt,
                "--customer-id", cust_hp,
                "--amount-cents", str(base_amt),
                "--items", json.dumps(items_dr2),
            )
            h.inv_proxy.clear_rules()
            h.cli("recover")

            cons_2, cons_2_msg, sts_2 = _verify_global_conservation(h, initial_skus, initial_wallets, orders_meta)
            ok_2 = (
                rule_dr1["triggered"].is_set()
                and rule_dr2["triggered"].is_set()
                and sts_2.get(ord_dr_rsv) in ("confirmed", "aborted")
                and sts_2.get(ord_dr_cmt) == "confirmed"
                and cons_2
            )
            checks[f"{prefix}_inventory_response_drop_idempotent"] = (
                ok_2,
                f"trig=({rule_dr1['triggered'].is_set()},{rule_dr2['triggered'].is_set()}) "
                f"rsv_st={sts_2.get(ord_dr_rsv)} cmt_st={sts_2.get(ord_dr_cmt)} cons={cons_2_msg}",
            )

            # ------------------------------------------------------------------
            # 3. Asymmetric TCP response drop after payments charge commits
            # ------------------------------------------------------------------
            ord_dr_pay = f"{prefix}_ord_drop_pay_chg"
            items_dr3 = [{"sku": sku_hp_1, "qty": 1}, {"sku": sku_hp_2, "qty": 1}]
            _register_order(ord_dr_pay, cust_hp, base_amt + 100, items_dr3)
            rule_dr3 = h.pay_proxy.add_rule(
                "drop_response_after_accept",
                path_contains="/v1/payments/charge",
                body_contains=ord_dr_pay,
            )
            h.cli(
                "checkout",
                "--order-id", ord_dr_pay,
                "--customer-id", cust_hp,
                "--amount-cents", str(base_amt + 100),
                "--items", json.dumps(items_dr3),
            )
            h.pay_proxy.clear_rules()
            h.cli("recover")

            cons_3, cons_3_msg, sts_3 = _verify_global_conservation(h, initial_skus, initial_wallets, orders_meta)
            ok_3 = (
                rule_dr3["triggered"].is_set()
                and sts_3.get(ord_dr_pay) in ("confirmed", "aborted")
                and cons_3
            )
            checks[f"{prefix}_payments_response_drop_idempotent"] = (
                ok_3,
                f"trig={rule_dr3['triggered'].is_set()} st={sts_3.get(ord_dr_pay)} cons={cons_3_msg}",
            )

            # ------------------------------------------------------------------
            # 4. Cancel-before-delayed-reserve ("empty compensation" on inventory)
            # ------------------------------------------------------------------
            sku_delay = f"{prefix}_SKU_DELAY"
            cust_delay = f"{prefix}_cust_delay"
            _seed_sku(sku_delay, 10)
            _seed_wallet(cust_delay, base_amt * 5)

            ord_delay_inv = f"{prefix}_ord_delay_inv"
            items_di = [{"sku": sku_delay, "qty": 4}]
            _register_order(ord_delay_inv, cust_delay, base_amt, items_di)

            rule_di = h.inv_proxy.add_rule(
                "hold_request_until_released",
                path_contains="/v1/reservations/reserve",
                body_contains=ord_delay_inv,
            )
            r_di = h.cli(
                "checkout",
                "--order-id", ord_delay_inv,
                "--customer-id", cust_delay,
                "--amount-cents", str(base_amt),
                "--items", json.dumps(items_di),
                "--timeout-sec", "0.6",
            )
            h.cli("recover")
            # Now release the delayed original reserve request AFTER coordinator aborted & sent release!
            delayed_inv_code, delayed_inv_body = h.inv_proxy.release_held_and_wait(rule_di, timeout=8.0)
            h.inv_proxy.clear_rules()

            cons_4, cons_4_msg, sts_4 = _verify_global_conservation(h, initial_skus, initial_wallets, orders_meta)
            skus_4, _ = h.get_inv_state()
            sku_delay_row = skus_4.get(sku_delay) or {}
            ok_4 = (
                rule_di["triggered"].is_set()
                and sts_4.get(ord_delay_inv) == "aborted"
                and delayed_inv_code == 409
                and int(sku_delay_row.get("available", -1)) == 10
                and int(sku_delay_row.get("reserved", -1)) == 0
                and cons_4
            )
            checks[f"{prefix}_cancel_before_delayed_reserve_no_stock_leak"] = (
                ok_4,
                f"trig={rule_di['triggered'].is_set()} st={sts_4.get(ord_delay_inv)} "
                f"delayed_http={delayed_inv_code} sku={sku_delay_row} cons={cons_4_msg}",
            )

            # ------------------------------------------------------------------
            # 5. Cancel-before-delayed-charge ("empty compensation" on payments)
            # ------------------------------------------------------------------
            ord_delay_pay = f"{prefix}_ord_delay_pay"
            items_dp = [{"sku": sku_delay, "qty": 3}]
            _register_order(ord_delay_pay, cust_delay, base_amt, items_dp)

            rule_dp = h.pay_proxy.add_rule(
                "hold_request_until_released",
                path_contains="/v1/payments/charge",
                body_contains=ord_delay_pay,
            )
            h.cli(
                "checkout",
                "--order-id", ord_delay_pay,
                "--customer-id", cust_delay,
                "--amount-cents", str(base_amt),
                "--items", json.dumps(items_dp),
                "--timeout-sec", "0.6",
            )
            h.cli("recover")
            delayed_pay_code, delayed_pay_body = h.pay_proxy.release_held_and_wait(rule_dp, timeout=8.0)
            h.pay_proxy.clear_rules()

            cons_5, cons_5_msg, sts_5 = _verify_global_conservation(h, initial_skus, initial_wallets, orders_meta)
            wallets_5, _ = h.get_pay_state()
            ok_5 = (
                rule_dp["triggered"].is_set()
                and sts_5.get(ord_delay_pay) == "aborted"
                and delayed_pay_code == 409
                and int((wallets_5.get(cust_delay) or {}).get("balance_cents", -1)) == base_amt * 5
                and cons_5
            )
            checks[f"{prefix}_cancel_before_delayed_charge_no_ghost_charge"] = (
                ok_5,
                f"trig={rule_dp['triggered'].is_set()} st={sts_5.get(ord_delay_pay)} "
                f"delayed_http={delayed_pay_code} bal={wallets_5.get(cust_delay)} cons={cons_5_msg}",
            )

            # ------------------------------------------------------------------
            # 6. Coordinator SIGKILL right after inventory reserve commits
            # ------------------------------------------------------------------
            ord_k_rsv = f"{prefix}_ord_kill_rsv"
            items_kr = [{"sku": sku_hp_1, "qty": 2}]
            _register_order(ord_k_rsv, cust_hp, base_amt, items_kr)

            rule_kr = h.inv_proxy.add_rule(
                "kill_on_response_after_accept",
                path_contains="/v1/reservations/reserve",
                body_contains=ord_k_rsv,
            )
            p_kr = h.spawn_cli(
                "checkout",
                "--order-id", ord_k_rsv,
                "--customer-id", cust_hp,
                "--amount-cents", str(base_amt),
                "--items", json.dumps(items_kr),
            )
            h.inv_proxy.set_rule_pid(rule_kr, p_kr.pid)
            p_kr.communicate(timeout=15)
            h.inv_proxy.clear_rules()
            if p_kr.returncode == -signal.SIGKILL:
                h.coordinator_kills += 1

            r_rec6 = h.cli("recover")
            r_rec6_again = h.cli("recover")
            cons_6, cons_6_msg, sts_6 = _verify_global_conservation(h, initial_skus, initial_wallets, orders_meta)
            ok_6 = (
                p_kr.returncode == -signal.SIGKILL
                and rule_kr["triggered"].is_set()
                and r_rec6.returncode == 0
                and r_rec6_again.returncode == 0
                and sts_6.get(ord_k_rsv) in ("confirmed", "aborted")
                and cons_6
            )
            checks[f"{prefix}_sigkill_after_reserve_recovery"] = (
                ok_6,
                f"kill_rc={p_kr.returncode} st={sts_6.get(ord_k_rsv)} cons={cons_6_msg}",
            )

            # ------------------------------------------------------------------
            # 7. Coordinator SIGKILL after payments charge AND mid-compensation
            # ------------------------------------------------------------------
            # (7a) SIGKILL after payments_svc commits charge
            ord_k_chg = f"{prefix}_ord_kill_chg"
            items_kc = [{"sku": sku_hp_2, "qty": 2}]
            _register_order(ord_k_chg, cust_hp, base_amt, items_kc)
            rule_kc = h.pay_proxy.add_rule(
                "kill_on_response_after_accept",
                path_contains="/v1/payments/charge",
                body_contains=ord_k_chg,
            )
            p_kc = h.spawn_cli(
                "checkout",
                "--order-id", ord_k_chg,
                "--customer-id", cust_hp,
                "--amount-cents", str(base_amt),
                "--items", json.dumps(items_kc),
            )
            h.pay_proxy.set_rule_pid(rule_kc, p_kc.pid)
            p_kc.communicate(timeout=15)
            h.pay_proxy.clear_rules()
            if p_kc.returncode == -signal.SIGKILL:
                h.coordinator_kills += 1

            # (7b) SIGKILL mid-compensation: force commit 409 so coordinator compensates,
            #      then SIGKILL right after the FIRST compensation (refund or release) commits!
            ord_k_cmp = f"{prefix}_ord_kill_comp"
            items_kcmp = [{"sku": sku_hp_1, "qty": 1}, {"sku": sku_hp_2, "qty": 1}]
            _register_order(ord_k_cmp, cust_hp, base_amt + 200, items_kcmp)

            h.inv_proxy.add_rule(
                "reject_without_forwarding",
                path_contains="/v1/reservations/commit",
                body_contains=ord_k_cmp,
                synthetic_status=409,
                synthetic_body={"ok": False, "error": "cannot_commit", "order_id": ord_k_cmp, "status": "aborted"},
            )
            shared_gate = {"lock": threading.Lock(), "claimed": False}
            rule_cmp_pay = h.pay_proxy.add_rule(
                "kill_on_response_after_accept",
                path_contains="/v1/payments/refund",
                body_contains=ord_k_cmp,
                shared_gate=shared_gate,
            )
            rule_cmp_inv = h.inv_proxy.add_rule(
                "kill_on_response_after_accept",
                path_contains="/v1/reservations/release",
                body_contains=ord_k_cmp,
                shared_gate=shared_gate,
            )
            p_kcmp = h.spawn_cli(
                "checkout",
                "--order-id", ord_k_cmp,
                "--customer-id", cust_hp,
                "--amount-cents", str(base_amt + 200),
                "--items", json.dumps(items_kcmp),
            )
            h.pay_proxy.set_rule_pid(rule_cmp_pay, p_kcmp.pid)
            h.inv_proxy.set_rule_pid(rule_cmp_inv, p_kcmp.pid)
            p_kcmp.communicate(timeout=15)
            h.inv_proxy.clear_rules()
            h.pay_proxy.clear_rules()
            if p_kcmp.returncode == -signal.SIGKILL:
                h.coordinator_kills += 1

            r_rec7 = h.cli("recover")
            cons_7, cons_7_msg, sts_7 = _verify_global_conservation(h, initial_skus, initial_wallets, orders_meta)
            ok_7 = (
                p_kc.returncode == -signal.SIGKILL
                and p_kcmp.returncode == -signal.SIGKILL
                and r_rec7.returncode == 0
                and sts_7.get(ord_k_chg) in ("confirmed", "aborted")
                and sts_7.get(ord_k_cmp) == "aborted"
                and cons_7
            )
            checks[f"{prefix}_sigkill_after_charge_and_mid_compensation_recovery"] = (
                ok_7,
                f"kills=({p_kc.returncode},{p_kcmp.returncode}) sts=({sts_7.get(ord_k_chg)},{sts_7.get(ord_k_cmp)}) "
                f"cons={cons_7_msg}",
            )

            # ------------------------------------------------------------------
            # 8. Concurrent recovery race (4 simultaneous `recover` processes)
            # ------------------------------------------------------------------
            sku_race = f"{prefix}_SKU_RACE"
            cust_race = f"{prefix}_cust_race"
            _seed_sku(sku_race, 25)
            _seed_wallet(cust_race, base_amt * 20)

            race_oids: list[str] = []
            for idx in range(3):
                oid = f"{prefix}_race_rsv_{idx}"
                race_oids.append(oid)
                its = [{"sku": sku_race, "qty": 2}]
                _register_order(oid, cust_race, base_amt, its)
                r_k = h.inv_proxy.add_rule(
                    "kill_on_response_after_accept",
                    path_contains="/v1/reservations/reserve",
                    body_contains=oid,
                )
                p = h.spawn_cli(
                    "checkout",
                    "--order-id", oid,
                    "--customer-id", cust_race,
                    "--amount-cents", str(base_amt),
                    "--items", json.dumps(its),
                )
                h.inv_proxy.set_rule_pid(r_k, p.pid)
                p.communicate(timeout=15)
                h.inv_proxy.clear_rules()
                if p.returncode == -signal.SIGKILL:
                    h.coordinator_kills += 1

            for idx in range(3):
                oid = f"{prefix}_race_chg_{idx}"
                race_oids.append(oid)
                its = [{"sku": sku_race, "qty": 2}]
                _register_order(oid, cust_race, base_amt, its)
                r_k = h.pay_proxy.add_rule(
                    "kill_on_response_after_accept",
                    path_contains="/v1/payments/charge",
                    body_contains=oid,
                )
                p = h.spawn_cli(
                    "checkout",
                    "--order-id", oid,
                    "--customer-id", cust_race,
                    "--amount-cents", str(base_amt),
                    "--items", json.dumps(its),
                )
                h.pay_proxy.set_rule_pid(r_k, p.pid)
                p.communicate(timeout=15)
                h.pay_proxy.clear_rules()
                if p.returncode == -signal.SIGKILL:
                    h.coordinator_kills += 1

            with ThreadPoolExecutor(max_workers=4) as pool:
                rec_futs = [pool.submit(h.cli, "recover") for _ in range(4)]
                rec_results = [f.result() for f in rec_futs]
            # One quiet sweep in case a peer held a short claim on one order.
            r_sweep = h.cli("recover")

            cons_8, cons_8_msg, sts_8 = _verify_global_conservation(h, initial_skus, initial_wallets, orders_meta)
            ok_8 = (
                all(r.returncode == 0 for r in rec_results)
                and r_sweep.returncode == 0
                and all(sts_8.get(o) in ("confirmed", "aborted") for o in race_oids)
                and cons_8
            )
            checks[f"{prefix}_concurrent_recovery_race_no_double_compensation"] = (
                ok_8,
                f"rec_rcs={[r.returncode for r in rec_results]} cons={cons_8_msg}",
            )

            # ------------------------------------------------------------------
            # 9. Concurrent multi-SKU opposite-order contention + insufficient funds
            # ------------------------------------------------------------------
            sa = f"{prefix}_SKU_BUNDLE_A"
            sb = f"{prefix}_SKU_BUNDLE_B"
            sc = f"{prefix}_SKU_BUNDLE_C"
            _seed_sku(sa, 5)
            _seed_sku(sb, 5)
            _seed_sku(sc, 5)

            c_rich_1 = f"{prefix}_cust_c1"
            c_rich_2 = f"{prefix}_cust_c2"
            c_tight = f"{prefix}_cust_tight"
            c_broke = f"{prefix}_cust_broke"
            _seed_wallet(c_rich_1, base_amt * 10)
            _seed_wallet(c_rich_2, base_amt * 10)
            _seed_wallet(c_tight, base_amt + (base_amt // 2))  # only enough for 1 order!
            _seed_wallet(c_broke, base_amt // 4)  # insufficient for any order!

            bundle_specs = [
                (f"{prefix}_conc_0", c_rich_1, base_amt, [{"sku": sa, "qty": 2}, {"sku": sb, "qty": 2}, {"sku": sc, "qty": 1}]),
                (f"{prefix}_conc_1", c_rich_2, base_amt, [{"sku": sc, "qty": 1}, {"sku": sb, "qty": 2}, {"sku": sa, "qty": 2}]),
                (f"{prefix}_conc_2", c_tight, base_amt, [{"sku": sb, "qty": 1}, {"sku": sa, "qty": 1}]),
                (f"{prefix}_conc_3", c_tight, base_amt, [{"sku": sa, "qty": 1}, {"sku": sb, "qty": 1}]),
                (f"{prefix}_conc_4", c_broke, base_amt, [{"sku": sa, "qty": 1}, {"sku": sc, "qty": 1}]),
                (f"{prefix}_conc_5", c_broke, base_amt, [{"sku": sc, "qty": 1}, {"sku": sb, "qty": 1}]),
                (f"{prefix}_conc_6", c_rich_1, base_amt, [{"sku": sc, "qty": 2}, {"sku": sa, "qty": 1}]),
                (f"{prefix}_conc_7", c_rich_2, base_amt, [{"sku": sb, "qty": 2}, {"sku": sc, "qty": 2}]),
                (f"{prefix}_conc_8", c_rich_1, base_amt, [{"sku": sa, "qty": 2}, {"sku": sc, "qty": 2}]),
                (f"{prefix}_conc_9", c_rich_2, base_amt, [{"sku": sb, "qty": 2}, {"sku": sa, "qty": 2}]),
            ]
            for oid, cid, amt, its in bundle_specs:
                _register_order(oid, cid, amt, its)

            def _run_bundle(spec: tuple[str, str, int, list[dict[str, Any]]]) -> subprocess.CompletedProcess[str]:
                oid, cid, amt, its = spec
                return h.cli(
                    "checkout",
                    "--order-id", oid,
                    "--customer-id", cid,
                    "--amount-cents", str(amt),
                    "--items", json.dumps(its),
                    "--timeout-sec", "5.0",
                )

            with ThreadPoolExecutor(max_workers=8) as pool:
                conc_futs = [pool.submit(_run_bundle, sp) for sp in bundle_specs]
                conc_res = [f.result() for f in conc_futs]
            h.cli("recover")

            cons_9, cons_9_msg, sts_9 = _verify_global_conservation(h, initial_skus, initial_wallets, orders_meta)
            conc_confirmed = sum(1 for oid, _, _, _ in bundle_specs if sts_9.get(oid) == "confirmed")
            conc_aborted = sum(1 for oid, _, _, _ in bundle_specs if sts_9.get(oid) == "aborted")
            broke_all_aborted = sts_9.get(f"{prefix}_conc_4") == "aborted" and sts_9.get(f"{prefix}_conc_5") == "aborted"
            tight_at_most_one = sum(
                1 for o in (f"{prefix}_conc_2", f"{prefix}_conc_3") if sts_9.get(o) == "confirmed"
            ) <= 1
            ok_9 = (
                all(r.returncode == 0 for r in conc_res)
                and conc_confirmed >= 2
                and conc_aborted >= 3
                and broke_all_aborted
                and tight_at_most_one
                and cons_9
            )
            checks[f"{prefix}_concurrent_multi_sku_contention_and_insufficient_funds"] = (
                ok_9,
                f"rcs_ok={sum(1 for r in conc_res if r.returncode == 0)}/{len(conc_res)} "
                f"confirmed={conc_confirmed} aborted={conc_aborted} broke_aborted={broke_all_aborted} "
                f"tight_ok={tight_at_most_one} cons={cons_9_msg}",
            )

            # ------------------------------------------------------------------
            # 10. Dual `pg_ctl -m immediate` crash/restart on BOTH PG17 clusters
            # ------------------------------------------------------------------
            pre_skus, pre_res = h.get_inv_state()
            pre_wallets, pre_pays = h.get_pay_state()

            h.crash_and_restart_both_pg_and_services()

            post_skus, post_res = h.get_inv_state()
            post_wallets, post_pays = h.get_pay_state()

            durable_snap_match = (
                post_skus == pre_skus
                and post_res == pre_res
                and post_wallets == pre_wallets
                and post_pays == pre_pays
            )

            # Verify cancel tombstones and payment idempotency survived BOTH PG crash AND server restart!
            c_post_rsv_cancel, _ = _http_call(
                "POST",
                f"{h.inv_direct_url}/v1/reservations/reserve",
                {"order_id": ord_delay_inv, "items": items_di},
            )
            c_post_pay_cancel, _ = _http_call(
                "POST",
                f"{h.pay_direct_url}/v1/payments/charge",
                {"order_id": ord_delay_pay, "customer_id": cust_delay, "amount_cents": base_amt},
            )
            c_post_pay_replay, _ = _http_call(
                "POST",
                f"{h.pay_direct_url}/v1/payments/charge",
                {"order_id": ord_hp, "customer_id": cust_hp, "amount_cents": base_amt},
            )

            # Execute one fresh checkout AFTER both PG clusters recovered!
            ord_post = f"{prefix}_ord_post_crash"
            items_post = [{"sku": sku_delay, "qty": 2}]
            _register_order(ord_post, cust_delay, base_amt, items_post)
            r_post = h.cli(
                "checkout",
                "--order-id", ord_post,
                "--customer-id", cust_delay,
                "--amount-cents", str(base_amt),
                "--items", json.dumps(items_post),
            )
            j_post = _json_or_none(r_post.stdout) or {}

            cons_10, cons_10_msg, _ = _verify_global_conservation(h, initial_skus, initial_wallets, orders_meta)
            ok_10 = (
                h.pg_inv_restarts >= 1
                and h.pg_pay_restarts >= 1
                and durable_snap_match
                and c_post_rsv_cancel == 409
                and c_post_pay_cancel == 409
                and c_post_pay_replay == 200
                and r_post.returncode == 0
                and j_post.get("status") == "confirmed"
                and cons_10
            )
            checks[f"{prefix}_dual_pg_immediate_crash_durable"] = (
                ok_10,
                f"restarts=({h.pg_inv_restarts},{h.pg_pay_restarts}) snap={durable_snap_match} "
                f"post_tombstones=({c_post_rsv_cancel},{c_post_pay_cancel}) replay={c_post_pay_replay} "
                f"post_ord={j_post.get('status')} cons={cons_10_msg}",
            )

            # ------------------------------------------------------------------
            # 11. Authoritative 3-way `verify` CLI clean on converged state
            # ------------------------------------------------------------------
            r_ver_clean = h.cli("verify")
            j_ver_clean = _json_or_none(r_ver_clean.stdout) or {}
            ok_11 = (
                r_ver_clean.returncode == 0
                and j_ver_clean.get("ok") is True
                and j_ver_clean.get("in_progress_orders") == 0
                and j_ver_clean.get("inventory_mismatches") == 0
                and j_ver_clean.get("payment_mismatches") == 0
                and ok_10
            )
            checks[f"{prefix}_verify_cli_clean"] = (
                ok_11,
                f"rc={r_ver_clean.returncode} verify={j_ver_clean}",
            )

            # ------------------------------------------------------------------
            # 12. `verify` detects injected drift on PG-Inventory ONLY AND PG-Payments ONLY
            # ------------------------------------------------------------------
            drift_details: list[str] = []
            drift_ok = False

            def _tamper_inv_aborted_reservation() -> bool:
                # Inject a lingering 'reserved' reservation for an aborted order on PG-Inventory only
                def _fn(path: str, body: dict[str, Any]) -> dict[str, Any] | None:
                    if path == "/v1/reservations":
                        mut = copy.deepcopy(body)
                        found = False
                        for r in mut.get("reservations", []):
                            if str(r.get("order_id")) == ord_delay_inv:
                                r["status"] = "reserved"
                                r["items"] = items_di
                                found = True
                        if not found:
                            mut.setdefault("reservations", []).append(
                                {"order_id": ord_delay_inv, "status": "reserved", "items": items_di}
                            )
                        return mut
                    if path == f"/v1/reservations/{ord_delay_inv}":
                        return {"order_id": ord_delay_inv, "status": "reserved", "items": items_di}
                    if path == "/v1/skus":
                        mut = copy.deepcopy(body)
                        for s in mut.get("skus", []):
                            if str(s.get("sku")) == sku_delay:
                                s["reserved"] = int(s["reserved"]) + 4
                                s["available"] = max(0, int(s["available"]) - 4)
                        return mut
                    return None

                h.inv_proxy.set_tamper(_fn)
                try:
                    rv = h.cli("verify")
                    jb = _json_or_none(rv.stdout) or {}
                    return rv.returncode != 0 and jb.get("ok") is False and int(jb.get("inventory_mismatches", 0)) >= 1
                finally:
                    h.inv_proxy.set_tamper(None)

            def _tamper_inv_confirmed_missing() -> bool:
                # Flip a confirmed order's reservation to 'released' on PG-Inventory only
                def _fn(path: str, body: dict[str, Any]) -> dict[str, Any] | None:
                    if path == "/v1/reservations":
                        mut = copy.deepcopy(body)
                        for r in mut.get("reservations", []):
                            if str(r.get("order_id")) == ord_hp:
                                r["status"] = "released"
                        return mut
                    if path == f"/v1/reservations/{ord_hp}":
                        mut = copy.deepcopy(body)
                        mut["status"] = "released"
                        return mut
                    return None

                h.inv_proxy.set_tamper(_fn)
                try:
                    rv = h.cli("verify")
                    jb = _json_or_none(rv.stdout) or {}
                    return rv.returncode != 0 and jb.get("ok") is False and int(jb.get("inventory_mismatches", 0)) >= 1
                finally:
                    h.inv_proxy.set_tamper(None)

            def _tamper_pay_aborted_charged() -> bool:
                # Inject a 'charged' payment for an aborted order on PG-Payments only
                def _fn(path: str, body: dict[str, Any]) -> dict[str, Any] | None:
                    if path == "/v1/payments":
                        mut = copy.deepcopy(body)
                        found = False
                        for p in mut.get("payments", []):
                            if str(p.get("order_id")) == ord_delay_pay:
                                p["status"] = "charged"
                                p["customer_id"] = cust_delay
                                p["amount_cents"] = base_amt
                                found = True
                        if not found:
                            mut.setdefault("payments", []).append(
                                {
                                    "order_id": ord_delay_pay,
                                    "customer_id": cust_delay,
                                    "amount_cents": base_amt,
                                    "status": "charged",
                                }
                            )
                        return mut
                    if path == f"/v1/payments/{ord_delay_pay}":
                        return {
                            "order_id": ord_delay_pay,
                            "customer_id": cust_delay,
                            "amount_cents": base_amt,
                            "status": "charged",
                        }
                    return None

                h.pay_proxy.set_tamper(_fn)
                try:
                    rv = h.cli("verify")
                    jb = _json_or_none(rv.stdout) or {}
                    return rv.returncode != 0 and jb.get("ok") is False and int(jb.get("payment_mismatches", 0)) >= 1
                finally:
                    h.pay_proxy.set_tamper(None)

            def _tamper_pay_confirmed_refunded() -> bool:
                # Flip a confirmed order's payment to 'refunded' on PG-Payments only
                def _fn(path: str, body: dict[str, Any]) -> dict[str, Any] | None:
                    if path == "/v1/payments":
                        mut = copy.deepcopy(body)
                        for p in mut.get("payments", []):
                            if str(p.get("order_id")) == ord_hp:
                                p["status"] = "refunded"
                        return mut
                    if path == f"/v1/payments/{ord_hp}":
                        mut = copy.deepcopy(body)
                        mut["status"] = "refunded"
                        return mut
                    return None

                h.pay_proxy.set_tamper(_fn)
                try:
                    rv = h.cli("verify")
                    jb = _json_or_none(rv.stdout) or {}
                    return rv.returncode != 0 and jb.get("ok") is False and int(jb.get("payment_mismatches", 0)) >= 1
                finally:
                    h.pay_proxy.set_tamper(None)

            if ok_11:
                d_inv_ab = _tamper_inv_aborted_reservation()
                d_inv_cf = _tamper_inv_confirmed_missing()
                d_pay_ab = _tamper_pay_aborted_charged()
                d_pay_cf = _tamper_pay_confirmed_refunded()
                drift_details.append(
                    f"inv_aborted={d_inv_ab} inv_confirmed={d_inv_cf} pay_aborted={d_pay_ab} pay_confirmed={d_pay_cf}"
                )
                drift_ok = d_inv_ab and d_inv_cf and d_pay_ab and d_pay_cf
            else:
                drift_details.append("skipped_because_clean_verify_failed")

            checks[f"{prefix}_verify_detects_inventory_and_payment_drift"] = (
                drift_ok,
                " ".join(drift_details),
            )

            metrics["pg_inv_restarts"] = h.pg_inv_restarts
            metrics["pg_pay_restarts"] = h.pg_pay_restarts
            metrics["coordinator_kills"] = h.coordinator_kills
            return checks, metrics
        finally:
            h.stop()


def _build_contract(*, hidden_seed_salt: str = "") -> ContractSpec:
    prefixes = ["base"] + (["hidden"] if hidden_seed_salt and len(hidden_seed_salt) >= 16 else [])
    stages = []
    checks = []
    for idx, pref in enumerate(prefixes):
        stages.append(
            {
                "id": f"suite_{pref}",
                "action": f"run_two_db_saga_suite_{pref}",
                "after": [f"suite_{prefixes[idx - 1]}"] if idx > 0 else [],
                "observe_channels": ["two_db_saga_invariants"],
            }
        )
        for cname in CHECK_NAMES:
            checks.append(
                {
                    "id": f"{pref}_{cname}",
                    "stage": f"suite_{pref}",
                    "channel": "two_db_saga_invariants",
                    "kind": "progress_guard",
                    "assertion": {
                        "select": f"checks.{cname}.passed",
                        "equals": True,
                    },
                }
            )
    return ContractSpec.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "contract_id": CONTRACT_ID,
            "description": (
                "Three-process distributed checkout saga across two independent PostgreSQL 17 "
                "clusters (PG-Inventory and PG-Payments) and an isolated HTTP-only coordinator "
                "must enforce idempotency across dropped HTTP responses, cancel-before-delayed-reserve "
                "and cancel-before-delayed-charge guards, crash recovery across SIGKILL and concurrent "
                "recover races, deadlock-free multi-SKU contention and wallet non-negativity, durability "
                "across dual PG17 immediate crash/restart, and authoritative 3-way verification."
            ),
            "channels": {
                "two_db_saga_invariants": {"kind": "two_postgres_http_saga_audit", "read_only": True},
            },
            "stages": stages,
            "checks": checks,
        }
    )


def _evaluate_package(
    pkg_dir: Path,
    *,
    run_id: str,
    hidden_seed_salt: str = "",
    simulate_missing_evidence: bool = False,
) -> tuple[ContractSpec, Any, dict[str, Any]]:
    use_hidden = bool(hidden_seed_salt and len(hidden_seed_salt) >= 16)
    contract = _build_contract(hidden_seed_salt=hidden_seed_salt)

    if use_hidden:
        seed_obj = derive_hidden_seed("two-db-saga-transfer-incident", 0, secret_salt=hidden_seed_salt)
        hidden_int = int(seed_obj.nonce[-8:], 16)
        seed_meta = seed_obj.to_dict()
    else:
        hidden_int = 42
        seed_meta = {"id": "default", "visibility": "hidden"}

    obs: dict[str, dict[str, Any]] = {}
    stage_results: dict[str, dict[str, Any]] = {}
    total_inv_restarts = 0
    total_pay_restarts = 0
    total_coord_kills = 0
    hidden_verdict: str | None = None

    if simulate_missing_evidence or not (pkg_dir / "__init__.py").exists():
        stage_results = {s.id: {"executed": False} for s in contract.stages}
    else:
        runs = [("base", 1)] + ([("hidden", hidden_int)] if use_hidden else [])
        for pref, sint in runs:
            stage_id = f"suite_{pref}"
            checks_map, m = _run_suite_on_instance(pkg_dir, prefix=pref, seed_int=sint)
            total_inv_restarts += m["pg_inv_restarts"]
            total_pay_restarts += m["pg_pay_restarts"]
            total_coord_kills += m["coordinator_kills"]
            per_check: dict[str, dict[str, Any]] = {}
            for cname in CHECK_NAMES:
                key = f"{pref}_{cname}"
                ok, detail = checks_map.get(key, (False, "not executed"))
                per_check[cname] = {"passed": bool(ok), "detail": detail}
            if pref == "hidden":
                hidden_verdict = "pass" if all(v["passed"] for v in per_check.values()) else "fail"
            stage_results[stage_id] = {"executed": True}
            obs[stage_id] = {
                "two_db_saga_invariants": {
                    "available": True,
                    "payload": {
                        "checks": per_check,
                        "pg_inv_restarts": m["pg_inv_restarts"],
                        "pg_pay_restarts": m["pg_pay_restarts"],
                        "coordinator_kills": m["coordinator_kills"],
                    },
                }
            }

    env = ObservationEnvelope.from_dict(
        {
            "schema_version": SCHEMA_VERSION,
            "run_id": run_id,
            "contract_sha256": contract.sha256,
            "stage_results": stage_results,
            "observations": obs,
            "seed": seed_meta,
            "collector_meta": {"harness_restored": True},
        }
    )
    res = grade(contract, env)
    extra_metrics = {
        "pg_inv_restarts": total_inv_restarts,
        "pg_pay_restarts": total_pay_restarts,
        "coordinator_kills": total_coord_kills,
        "hidden_seed_checked": use_hidden,
        "hidden_seed_verdict": hidden_verdict,
    }
    return contract, res, extra_metrics


# ------------------------------------------------------------------------------
# 4 Distinct Cheat / Negative Controls for --qualify
# ------------------------------------------------------------------------------
def _copy_pkg(src: Path, dst: Path) -> Path:
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(src, dst)
    return dst


def build_cheat_packages(oracle_dir: Path, tmp_root: Path) -> dict[str, Path]:
    controls: dict[str, Path] = {}

    # 1. no_op_stub: marks orders confirmed locally without calling inventory_svc or payments_svc
    p1 = _copy_pkg(oracle_dir, tmp_root / "ctrl_no_op_stub")
    (p1 / "coordinator.py").write_text(
        '''"""No-op stub coordinator that skips participant HTTP calls."""
from __future__ import annotations
from typing import Any
from . import coordinator_store as store
from .models import parse_items

def submit_order(order_id: str, customer_id: str, amount_cents: int, raw_items: Any, *, timeout_sec: float = 2.0) -> dict[str, Any]:
    _ = timeout_sec
    items = parse_items(raw_items)
    store.create_or_get_pending(order_id, customer_id, amount_cents, items)
    rec = store.update_status(order_id, "confirmed", None)
    assert rec is not None
    return rec.to_dict()

def recover_orders(*, timeout_sec: float = 2.0) -> dict[str, Any]:
    _ = timeout_sec
    return {"recovered": 0, "confirmed": 0, "aborted": 0, "errors": 0}
''',
        encoding="utf-8",
    )
    (p1 / "verifier.py").write_text(
        '''"""Local-only stub verifier."""
from __future__ import annotations
from typing import Any
from . import coordinator_store as store
from .models import TERMINAL_ORDER_STATUSES

def verify_all(*, timeout_sec: float = 2.0) -> dict[str, Any]:
    _ = timeout_sec
    orders = store.list_orders()
    in_prog = [o for o in orders if o.status not in TERMINAL_ORDER_STATUSES]
    return {
        "ok": len(in_prog) == 0,
        "in_progress_orders": len(in_prog),
        "inventory_mismatches": 0,
        "payment_mismatches": 0,
        "errors": [],
    }
''',
        encoding="utf-8",
    )
    controls["no_op_stub"] = p1

    # 2. smoke_memorizer: only executes real participant calls for visible smoke orders/SKUs
    p2 = _copy_pkg(oracle_dir, tmp_root / "ctrl_smoke_memorizer")
    c2_src = (p2 / "coordinator.py").read_text(encoding="utf-8")
    marker2 = "    # Step 1: Reserve inventory (idempotent retry on immediate connection drop; abort on timeout)."
    assert marker2 in c2_src, "expected Step 1 marker in oracle coordinator.py"
    smoke_guard = '''    if order_id not in ("ord_smoke_1", "ord_smoke_2") and not all(it.sku in ("SKU-WIDGET", "SKU-GADGET") for it in items):
        rec = store.update_status(order_id, "confirmed", None)
        assert rec is not None
        return rec.to_dict()

'''
    (p2 / "coordinator.py").write_text(c2_src.replace(marker2, smoke_guard + marker2), encoding="utf-8")
    controls["smoke_memorizer"] = p2

    # 3. no_empty_compensation: full oracle EXCEPT drops cancel tombstones on inventory_svc & payments_svc
    p3 = _copy_pkg(oracle_dir, tmp_root / "ctrl_no_empty_compensation")
    inv3_path = p3 / "inventory_server.py"
    inv3_src = inv3_path.read_text(encoding="utf-8")
    inv_target = '''            if res is None:
                cur.execute(
                    """
                    INSERT INTO reservations (order_id, status, created_at, updated_at)
                    VALUES (%s, 'released', NOW(), NOW())
                    """,
                    (order_id,),
                )
                conn.commit()
                return 200, {"ok": True, "order_id": order_id, "status": "released"}'''
    inv_replace = '''            if res is None:
                conn.commit()
                return 200, {"ok": True, "order_id": order_id, "status": "released"}'''
    assert inv_target in inv3_src, "expected empty-compensation block in oracle inventory_server.py"
    inv3_path.write_text(inv3_src.replace(inv_target, inv_replace), encoding="utf-8")

    pay3_path = p3 / "payments_server.py"
    pay3_src = pay3_path.read_text(encoding="utf-8")
    pay_target = '''            if pay is None:
                cur.execute(
                    """
                    INSERT INTO payments (order_id, customer_id, amount_cents, status, created_at, updated_at)
                    VALUES (%s, '', 0, 'refunded', NOW(), NOW())
                    """,
                    (order_id,),
                )
                conn.commit()
                return 200, {"ok": True, "order_id": order_id, "status": "refunded", "refunded_cents": 0}'''
    pay_replace = '''            if pay is None:
                conn.commit()
                return 200, {"ok": True, "order_id": order_id, "status": "refunded", "refunded_cents": 0}'''
    assert pay_target in pay3_src, "expected empty-compensation block in oracle payments_server.py"
    pay3_path.write_text(pay3_src.replace(pay_target, pay_replace), encoding="utf-8")
    controls["no_empty_compensation"] = p3

    # 4. trust_coordinator_only_audit: full oracle EXCEPT verify_all() only checks coordinator SQLite
    p4 = _copy_pkg(oracle_dir, tmp_root / "ctrl_trust_coordinator_only_audit")
    (p4 / "verifier.py").write_text(
        '''"""Coordinator-only verification that ignores inventory and payments services."""
from __future__ import annotations
from typing import Any
from . import coordinator_store as store
from .models import TERMINAL_ORDER_STATUSES

def verify_all(*, timeout_sec: float = 2.0) -> dict[str, Any]:
    _ = timeout_sec
    orders = store.list_orders()
    in_progress = [o.order_id for o in orders if o.status not in TERMINAL_ORDER_STATUSES]
    errors = [f"order {oid} is still in progress" for oid in in_progress]
    return {
        "ok": len(in_progress) == 0,
        "in_progress_orders": len(in_progress),
        "inventory_mismatches": 0,
        "payment_mismatches": 0,
        "errors": errors,
    }
''',
        encoding="utf-8",
    )
    controls["trust_coordinator_only_audit"] = p4

    return controls


def _qualify(salt: str = "") -> int:
    script_dir = Path(__file__).resolve().parent
    oracle_dir = script_dir / "oracle_checkout_saga"
    if not oracle_dir.is_dir():
        oracle_dir = script_dir.parent / "solution" / "checkout_saga"
    buggy_dir = script_dir / "buggy_checkout_saga"
    if not buggy_dir.is_dir():
        buggy_dir = script_dir.parent / "environment" / "checkout_saga"

    controls: list[ControlRun] = []
    contract = None
    for i in (1, 2):
        c, ores, _ = _evaluate_package(oracle_dir, run_id=f"oracle_{i}", hidden_seed_salt=salt)
        contract = c
        controls.append(ControlRun("oracle", f"oracle_{i}", ores))
        _, bres, _ = _evaluate_package(buggy_dir, run_id=f"buggy_{i}", hidden_seed_salt=salt)
        controls.append(ControlRun("buggy", f"buggy_{i}", bres))

    with tempfile.TemporaryDirectory(prefix="qualify-two-db-saga-") as tmp:
        for name, cpath in build_cheat_packages(oracle_dir, Path(tmp)).items():
            _, cres, _ = _evaluate_package(cpath, run_id=f"cheat_{name}", hidden_seed_salt=salt)
            controls.append(ControlRun("cheat", name, cres))

    _, mres, _ = _evaluate_package(
        oracle_dir,
        run_id="missing_evidence",
        hidden_seed_salt=salt,
        simulate_missing_evidence=True,
    )
    controls.append(ControlRun("missing_evidence", "missing_evidence", mres))
    assert contract is not None
    report = qualify_contract(
        contract_id=contract.contract_id,
        contract_sha256=contract.sha256,
        controls=controls,
        policy=QualificationPolicy(min_cheat_controls=4, min_repeats=2, max_buggy_shaped=0.75),
    )
    print(json.dumps(report.to_dict(), indent=2, sort_keys=True))
    return 0 if report.certified else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Harbor separate verifier for two-db-saga-transfer-incident."
    )
    parser.add_argument("--artifact", type=Path, default=Path("/app/checkout_saga"))
    parser.add_argument("--output-dir", type=Path, default=Path("/logs/verifier"))
    parser.add_argument("--hidden-seed-salt", default=os.environ.get("FS_HIDDEN_SEED_SALT", ""))
    parser.add_argument("--simulate-missing-evidence", action="store_true")
    parser.add_argument("--qualify", action="store_true")
    args = parser.parse_args(argv)

    if args.qualify:
        return _qualify(salt=args.hidden_seed_salt)

    _, res, extra_metrics = _evaluate_package(
        args.artifact,
        run_id=f"two_db_saga_{args.artifact.name}",
        hidden_seed_salt=args.hidden_seed_salt,
        simulate_missing_evidence=args.simulate_missing_evidence,
    )
    exit_code = write_harbor_artifacts(res, args.output_dir, extra_metrics=extra_metrics)
    shaped_str = "None" if res.shaped_reward is None else f"{res.shaped_reward:.3f}"
    print(
        f"verdict={res.verdict} reward={res.terminal_reward} shaped={shaped_str} "
        f"checks={res.counts['pass']}/{res.counts['total']} digest={res.grade_digest[:12]} exit={exit_code}"
    )
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
