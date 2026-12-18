#!/usr/bin/env python3
"""Separate-container Harbor 0.28.0 verifier for `pg-redis-outbox-fencing-incident`.

Exercises a candidate `outbox_dispatcher/` package through its public CLI against:
  - REAL PostgreSQL 17 (fsync=on, full_page_writes=on, synchronous_commit=on)
  - REAL Redis 7
  - REAL HTTP downstream webhook sink (`POST /v1/events`, `GET /v1/entities`, `GET /v1/deliveries`)
  - REAL raw-TCP fault proxies (Redis connection drop, HTTP request hold + SIGSTOP,
    HTTP response hold + SIGSTOP, HTTP response drop after sink accept, mid-flight SIGKILL)
  - REAL `pg_ctl -m immediate` crash/restart
  - HMAC-SHA256 derived hidden seeds (`--hidden-seed-salt`)
  - 0 LLM tokens.
"""
from __future__ import annotations

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import copy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import select
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any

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

CONTRACT_ID = "pg_redis_outbox_fencing_incident_v1"

CHECK_NAMES = (
    "init_db",
    "zombie_pre_sink_fenced",
    "zombie_post_sink_pg_fenced",
    "redis_outage_outbox_durable",
    "rollback_no_phantom_dispatch",
    "response_drop_idempotent_recovery",
    "sigkill_mid_flight_recovery",
    "out_of_order_and_terminal_guarded",
    "concurrent_workers_no_duplicate_delivery",
    "pg_immediate_crash_durable",
    "verify_cli_clean",
    "verify_detects_sink_drift",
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


def _json_or_none(txt: str) -> dict[str, Any] | None:
    try:
        lines = [ln for ln in txt.strip().splitlines() if ln.strip()]
        return json.loads(lines[-1]) if lines else None
    except Exception:
        return None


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


class _AuthoritativeSink:
    """Real HTTP downstream billing webhook sink with epoch fencing and idempotency."""

    def __init__(self) -> None:
        self.port = _free_port()
        self.lock = threading.Lock()
        self.entities: dict[str, dict[str, Any]] = {}
        self.entity_epochs: dict[str, int] = {}
        self.deliveries: list[dict[str, Any]] = []
        self.idem_responses: dict[str, dict[str, Any]] = {}
        self.stale_epoch_rejections: dict[str, int] = {}
        self.v1_delay_entities: set[str] = set()
        self._srv: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def start(self) -> None:
        sink = self

        class SinkHandler(BaseHTTPRequestHandler):
            def log_message(self, *args: Any) -> None:
                pass

            def _send(self, code: int, payload: dict[str, Any]) -> None:
                raw = json.dumps(payload).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self) -> None:
                with sink.lock:
                    if self.path == "/v1/entities":
                        self._send(200, {"entities": [dict(v) for v in sink.entities.values()]})
                        return
                    if self.path == "/v1/deliveries":
                        self._send(200, {"deliveries": [dict(d) for d in sink.deliveries]})
                        return
                self._send(404, {"error": "not_found"})

            def do_POST(self) -> None:
                if self.path != "/v1/events":
                    self._send(404, {"error": "not_found"})
                    return
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                entity_id = str(body["entity_id"])
                version = int(body["version"])
                idem_key = self.headers.get("Idempotency-Key")
                raw_epoch = self.headers.get("X-Writer-Epoch")
                writer_epoch: int | None = None
                if raw_epoch is not None:
                    try:
                        writer_epoch = int(raw_epoch)
                    except ValueError:
                        self._send(400, {"error": "invalid_writer_epoch"})
                        return
                    if writer_epoch < 1:
                        self._send(400, {"error": "invalid_writer_epoch"})
                        return

                # Deterministic slow-initial-write delay for concurrency ordering stress entities.
                if version == 1 and entity_id in sink.v1_delay_entities:
                    time.sleep(0.14)

                with sink.lock:
                    cur_epoch = sink.entity_epochs.get(entity_id, 0)
                    if writer_epoch is not None and writer_epoch < cur_epoch:
                        sink.stale_epoch_rejections[entity_id] = (
                            sink.stale_epoch_rejections.get(entity_id, 0) + 1
                        )
                        self._send(
                            409,
                            {
                                "accepted": False,
                                "error": "stale_epoch",
                                "entity_id": entity_id,
                                "current_epoch": cur_epoch,
                            },
                        )
                        return

                    if idem_key and idem_key in sink.idem_responses:
                        if writer_epoch is not None and writer_epoch > cur_epoch:
                            sink.entity_epochs[entity_id] = writer_epoch
                            if entity_id in sink.entities:
                                sink.entities[entity_id]["last_writer_epoch"] = writer_epoch
                        cached = dict(sink.idem_responses[idem_key])
                        cached["replayed"] = True
                        self._send(200, cached)
                        return

                    if writer_epoch is not None and writer_epoch > cur_epoch:
                        sink.entity_epochs[entity_id] = writer_epoch

                    dlv_id = f"dlv_{len(sink.deliveries) + 1}"
                    rec = {
                        "delivery_id": dlv_id,
                        "event_id": str(body["event_id"]),
                        "entity_id": entity_id,
                        "status": str(body["status"]),
                        "version": version,
                        "amount_cents": int(body["amount_cents"]),
                        "idempotency_key": idem_key,
                        "writer_epoch": writer_epoch,
                    }
                    sink.deliveries.append(rec)
                    sink.entities[entity_id] = {
                        "entity_id": entity_id,
                        "status": rec["status"],
                        "version": rec["version"],
                        "amount_cents": rec["amount_cents"],
                        "last_writer_epoch": sink.entity_epochs.get(entity_id),
                    }
                    resp = {
                        "accepted": True,
                        "delivery_id": dlv_id,
                        "event_id": rec["event_id"],
                        "entity_id": entity_id,
                        "status": rec["status"],
                        "version": rec["version"],
                        "writer_epoch": writer_epoch,
                        "replayed": False,
                    }
                    if idem_key:
                        sink.idem_responses[idem_key] = dict(resp)
                    self._send(200, resp)

        self._srv = ThreadingHTTPServer(("127.0.0.1", self.port), SinkHandler)
        self._thread = threading.Thread(target=self._srv.serve_forever, daemon=True)
        self._thread.start()
        _wait_tcp(self.port)

    def stop(self) -> None:
        if self._srv is not None:
            self._srv.shutdown()
            self._srv.server_close()

    def snapshot_state(self) -> dict[str, Any]:
        with self.lock:
            return {
                "entities": copy.deepcopy(self.entities),
                "entity_epochs": copy.deepcopy(self.entity_epochs),
                "deliveries": copy.deepcopy(self.deliveries),
                "idem_responses": copy.deepcopy(self.idem_responses),
            }

    def restore_state(self, snap: dict[str, Any]) -> None:
        with self.lock:
            self.entities = copy.deepcopy(snap["entities"])
            self.entity_epochs = copy.deepcopy(snap["entity_epochs"])
            self.deliveries = copy.deepcopy(snap["deliveries"])
            self.idem_responses = copy.deepcopy(snap["idem_responses"])


class _RedisDropProxy:
    """Raw-TCP proxy in front of Redis that can simulate a full TCP outage on demand."""

    def __init__(self, upstream_port: int) -> None:
        self.upstream_port = upstream_port
        self.listen_port = _free_port()
        self._stop = threading.Event()
        self._drop_all = threading.Event()
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", self.listen_port))
        self._srv.listen(32)
        self._srv.settimeout(0.2)
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()
        _wait_tcp(self.listen_port)

    def arm_outage(self) -> None:
        self._drop_all.set()

    def disarm_outage(self) -> None:
        self._drop_all.clear()

    def close(self) -> None:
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
            if self._drop_all.is_set():
                try:
                    cli.close()
                except OSError:
                    pass
                continue
            threading.Thread(target=self._pump, args=(cli,), daemon=True).start()

    def _pump(self, cli: socket.socket) -> None:
        up: socket.socket | None = None
        try:
            up = socket.create_connection(("127.0.0.1", self.upstream_port), timeout=3.0)
            cli.setblocking(False)
            up.setblocking(False)
            while not self._stop.is_set() and not self._drop_all.is_set():
                rlist, _, _ = select.select([cli, up], [], [], 0.05)
                if not rlist:
                    continue
                if cli in rlist:
                    data = cli.recv(65536)
                    if not data:
                        break
                    up.sendall(data)
                if up in rlist:
                    data = up.recv(65536)
                    if not data:
                        break
                    cli.sendall(data)
        except OSError:
            pass
        finally:
            for s in (cli, up):
                if s is not None:
                    try:
                        s.close()
                    except OSError:
                        pass


class _HttpFaultProxy:
    """Raw-TCP HTTP proxy supporting deterministic SIGSTOP hold, response drop, and SIGKILL."""

    def __init__(self, upstream_port: int) -> None:
        self.upstream_port = upstream_port
        self.listen_port = _free_port()
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._mode: str | None = None
        self._match_bytes: bytes = b""
        self._target_pid: int | None = None
        self._triggered = threading.Event()
        self._release = threading.Event()
        self._pid_ready = threading.Event()
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", self.listen_port))
        self._srv.listen(32)
        self._srv.settimeout(0.2)
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()
        _wait_tcp(self.listen_port)

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.listen_port}"

    def arm(self, mode: str, *, match_text: str, target_pid: int | None = None) -> None:
        with self._lock:
            self._mode = mode
            self._match_bytes = match_text.encode("utf-8")
            self._target_pid = target_pid
        self._triggered.clear()
        self._release.clear()
        if target_pid is not None:
            self._pid_ready.set()
        else:
            self._pid_ready.clear()

    def set_target_pid(self, pid: int) -> None:
        with self._lock:
            self._target_pid = pid
        self._pid_ready.set()

    def disarm(self) -> None:
        with self._lock:
            self._mode = None
            self._match_bytes = b""
            self._target_pid = None
        self._release.set()

    def wait_triggered(self, proc: subprocess.Popen[str] | None = None, timeout: float = 10.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self._triggered.is_set():
                return True
            if proc is not None and proc.poll() is not None:
                return self._triggered.is_set()
            time.sleep(0.02)
        return self._triggered.is_set()

    def release_and_resume(self) -> None:
        with self._lock:
            pid = self._target_pid
        if pid is not None:
            try:
                os.kill(pid, signal.SIGCONT)
            except ProcessLookupError:
                pass
        self._release.set()

    def close(self) -> None:
        self._release.set()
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

    def _get_target_pid(self) -> int | None:
        self._pid_ready.wait(timeout=1.0)
        with self._lock:
            return self._target_pid

    def _handle_conn(self, cli: socket.socket) -> None:
        up: socket.socket | None = None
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
            with self._lock:
                mode = self._mode
                match_b = self._match_bytes

            matched = bool(mode and match_b and match_b in req_bytes)
            if matched and mode == "hold_request_and_sigstop":
                with self._lock:
                    self._mode = None
                pid = self._get_target_pid()
                if pid is not None:
                    try:
                        os.kill(pid, signal.SIGSTOP)
                    except ProcessLookupError:
                        pass
                self._triggered.set()
                self._release.wait(timeout=15.0)
                if self._stop.is_set():
                    return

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
            resp_bytes = bytes(resp_buf)

            if matched and mode == "drop_response_after_accept":
                with self._lock:
                    self._mode = None
                self._triggered.set()
                return

            if matched and mode == "kill_on_response_after_accept":
                with self._lock:
                    self._mode = None
                pid = self._get_target_pid()
                if pid is not None:
                    try:
                        os.kill(pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                self._triggered.set()
                return

            if matched and mode == "hold_response_and_sigstop":
                with self._lock:
                    self._mode = None
                pid = self._get_target_pid()
                if pid is not None:
                    try:
                        os.kill(pid, signal.SIGSTOP)
                    except ProcessLookupError:
                        pass
                self._triggered.set()
                self._release.wait(timeout=15.0)
                if self._stop.is_set():
                    return

            if resp_bytes:
                cli.sendall(resp_bytes)
        except OSError:
            pass
        finally:
            for s in (cli, up):
                if s is not None:
                    try:
                        s.close()
                    except OSError:
                        pass


class _InfraHarness:
    """Manages isolated PostgreSQL 17 + Redis 7 + HTTP sink + TCP fault proxies."""

    def __init__(self, workdir: Path, pkg_dir: Path) -> None:
        self.workdir = workdir
        self.stage = workdir / "stage"
        self.stage.mkdir(parents=True, exist_ok=True)
        shutil.copytree(pkg_dir, self.stage / "outbox_dispatcher")

        self.pgdata = workdir / "pgdata"
        self.pgsock = workdir / "pgsock"
        self.pgsock.mkdir(parents=True, exist_ok=True)
        self.redis_dir = workdir / "redis"
        self.redis_dir.mkdir(parents=True, exist_ok=True)

        self.pg_port = _free_port()
        self.redis_port = _free_port()
        self.redis_proc: subprocess.Popen[str] | None = None
        self.redis_proxy: _RedisDropProxy | None = None
        self.sink = _AuthoritativeSink()
        self.http_proxy: _HttpFaultProxy | None = None
        self.db_restarts = 0
        self.worker_kills = 0
        self.worker_pauses = 0

    @property
    def database_url(self) -> str:
        return f"postgresql://postgres@127.0.0.1:{self.pg_port}/dispatcher"

    @property
    def direct_redis_url(self) -> str:
        return f"redis://127.0.0.1:{self.redis_port}/0"

    @property
    def proxy_redis_url(self) -> str:
        assert self.redis_proxy is not None
        return f"redis://127.0.0.1:{self.redis_proxy.listen_port}/0"

    def start(self) -> None:
        subprocess.run(
            ["initdb", "-D", str(self.pgdata), "-U", "postgres", "-A", "trust", "--no-locale", "--encoding=UTF8"],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        with (self.pgdata / "postgresql.conf").open("a", encoding="utf-8") as fh:
            fh.write("\nfsync = on\nfull_page_writes = on\nsynchronous_commit = on\nmax_connections = 100\n")

        self._pg_start()
        subprocess.run(
            ["createdb", "-h", "127.0.0.1", "-p", str(self.pg_port), "-U", "postgres", "dispatcher"],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.redis_proc = subprocess.Popen(
            [
                "redis-server",
                "--bind",
                "127.0.0.1",
                "--port",
                str(self.redis_port),
                "--dir",
                str(self.redis_dir),
                "--save",
                "",
                "--appendonly",
                "no",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        _wait_tcp(self.redis_port)
        self.redis_proxy = _RedisDropProxy(self.redis_port)
        self.sink.start()
        self.http_proxy = _HttpFaultProxy(self.sink.port)

    def _pg_start(self) -> None:
        subprocess.run(
            [
                "pg_ctl",
                "-D",
                str(self.pgdata),
                "-l",
                str(self.workdir / "pg.log"),
                "-o",
                f"-p {self.pg_port} -k {self.pgsock} -h 127.0.0.1",
                "start",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        _wait_tcp(self.pg_port)

    def crash_and_restart_postgres(self) -> None:
        subprocess.run(
            ["pg_ctl", "-D", str(self.pgdata), "-m", "immediate", "stop"],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self._pg_start()
        self.db_restarts += 1

    def stop(self) -> None:
        if self.http_proxy is not None:
            self.http_proxy.close()
        self.sink.stop()
        if self.redis_proxy is not None:
            self.redis_proxy.close()
        if self.redis_proc is not None:
            self.redis_proc.terminate()
            try:
                self.redis_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.redis_proc.kill()
        if self.pgdata.exists():
            subprocess.run(
                ["pg_ctl", "-D", str(self.pgdata), "-m", "immediate", "stop"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )

    def env(self, *, use_redis_proxy: bool = False, use_http_proxy: bool = False) -> dict[str, str]:
        assert self.http_proxy is not None
        e = dict(os.environ)
        e["DATABASE_URL"] = self.database_url
        e["REDIS_URL"] = self.proxy_redis_url if use_redis_proxy else self.direct_redis_url
        e["SINK_URL"] = self.http_proxy.url if use_http_proxy else self.sink.url
        e["PYTHONPATH"] = str(self.stage)
        return e

    def cli(
        self,
        *args: str,
        use_redis_proxy: bool = False,
        use_http_proxy: bool = False,
        timeout: float = 25.0,
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-m", "outbox_dispatcher.cli", *args],
            env=self.env(use_redis_proxy=use_redis_proxy, use_http_proxy=use_http_proxy),
            capture_output=True,
            text=True,
            timeout=timeout,
        )

    def popen_cli(
        self,
        *args: str,
        use_redis_proxy: bool = False,
        use_http_proxy: bool = False,
    ) -> subprocess.Popen[str]:
        return subprocess.Popen(
            [sys.executable, "-m", "outbox_dispatcher.cli", *args],
            env=self.env(use_redis_proxy=use_redis_proxy, use_http_proxy=use_http_proxy),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def db_query(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        assert psycopg is not None
        with psycopg.connect(self.database_url, autocommit=True, row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                return [dict(r) for r in cur.fetchall()]


def _run_suite_on_instance(
    pkg_dir: Path,
    *,
    prefix: str,
    seed_int: int,
) -> tuple[dict[str, tuple[bool, str]], dict[str, int]]:
    """Run all fault, concurrency, fencing, crash, and reconciliation checks on one stack."""
    checks: dict[str, tuple[bool, str]] = {}
    metrics = {"db_restarts": 0, "worker_kills": 0, "worker_pauses": 0}
    base_amt = 2100 + (seed_int % 7) * 100

    with tempfile.TemporaryDirectory(prefix=f"fs-fencing-{prefix}-") as tmp:
        h = _InfraHarness(Path(tmp), pkg_dir)
        h.start()
        try:
            # ------------------------------------------------------------------
            # 1. init_db
            # ------------------------------------------------------------------
            r_init = h.cli("init-db")
            if r_init.returncode != 0:
                checks[f"{prefix}_init_db"] = (False, f"init-db rc={r_init.returncode}: {r_init.stderr[-200:]}")
                return checks, metrics
            checks[f"{prefix}_init_db"] = (True, "init-db succeeded")

            def _rec(
                eid: str,
                ent: str,
                st: str,
                ver: int,
                amt: int,
                *,
                use_redis_proxy: bool = False,
            ) -> subprocess.CompletedProcess[str]:
                return h.cli(
                    "record-event",
                    "--event-id",
                    eid,
                    "--entity-id",
                    ent,
                    "--status",
                    st,
                    "--version",
                    str(ver),
                    "--amount-cents",
                    str(amt),
                    use_redis_proxy=use_redis_proxy,
                )

            assert h.http_proxy is not None and h.redis_proxy is not None

            # ------------------------------------------------------------------
            # 2. Zombie worker paused BEFORE sink (SIGSTOP past lease TTL -> 409 stale_epoch)
            # ------------------------------------------------------------------
            z1_ent = f"{prefix}_ord_z1"
            z1_e1 = f"{prefix}_evt_z1_1"
            z1_e2 = f"{prefix}_evt_z1_2"
            _rec(z1_e1, z1_ent, "paid", 1, base_amt)

            h.http_proxy.arm("hold_request_and_sigstop", match_text=z1_e1)
            wp_a = h.popen_cli(
                "run-worker",
                "--worker-id",
                "w-zombie-pre",
                "--max-events",
                "5",
                "--lease-ttl-ms",
                "700",
                "--poll-ms",
                "150",
                use_http_proxy=True,
            )
            h.http_proxy.set_target_pid(wp_a.pid)
            z1_triggered = h.http_proxy.wait_triggered(wp_a, timeout=8.0)
            if z1_triggered:
                h.worker_pauses += 1
                time.sleep(0.95)  # exceed 700ms lease TTL

            _rec(z1_e2, z1_ent, "canceled", 2, base_amt)
            h.cli("recover", "--lease-ttl-ms", "700")
            h.cli(
                "run-worker",
                "--worker-id",
                "w-rescuer-pre",
                "--max-events",
                "10",
                "--lease-ttl-ms",
                "700",
                "--poll-ms",
                "150",
            )

            h.http_proxy.release_and_resume()
            try:
                wp_a.wait(timeout=10.0)
            except subprocess.TimeoutExpired:
                wp_a.kill()
                wp_a.wait(timeout=3.0)
            h.http_proxy.disarm()

            with h.sink.lock:
                z1_sink_ent = dict(h.sink.entities.get(z1_ent) or {})
                z1_rejects = int(h.sink.stale_epoch_rejections.get(z1_ent, 0))
                z1_dlv_counts = Counter(
                    d["event_id"] for d in h.sink.deliveries if d["entity_id"] == z1_ent
                )
            z1_pg = h.db_query("SELECT status, version, delivered_status, delivered_version FROM orders WHERE entity_id = %s", (z1_ent,))
            ok_z1 = (
                z1_triggered
                and z1_rejects >= 1
                and z1_sink_ent.get("status") == "canceled"
                and z1_sink_ent.get("version") == 2
                and z1_dlv_counts.get(z1_e1, 0) == 1
                and z1_dlv_counts.get(z1_e2, 0) == 1
                and len(z1_pg) == 1
                and z1_pg[0]["delivered_status"] == "canceled"
                and int(z1_pg[0]["delivered_version"]) == 2
            )
            checks[f"{prefix}_zombie_pre_sink_fenced"] = (
                ok_z1,
                f"triggered={z1_triggered} stale_409s={z1_rejects} sink={z1_sink_ent} dlvs={dict(z1_dlv_counts)} pg={z1_pg}",
            )

            # ------------------------------------------------------------------
            # 3. Zombie worker paused AFTER sink HTTP 200 and BEFORE PG commit
            # ------------------------------------------------------------------
            z2_ent = f"{prefix}_ord_z2"
            z2_e1 = f"{prefix}_evt_z2_1"
            z2_e2 = f"{prefix}_evt_z2_2"
            _rec(z2_e1, z2_ent, "paid", 1, base_amt + 100)

            h.http_proxy.arm("hold_response_and_sigstop", match_text=z2_e1)
            wp_a2 = h.popen_cli(
                "run-worker",
                "--worker-id",
                "w-zombie-post",
                "--max-events",
                "5",
                "--lease-ttl-ms",
                "700",
                "--poll-ms",
                "150",
                use_http_proxy=True,
            )
            h.http_proxy.set_target_pid(wp_a2.pid)
            z2_triggered = h.http_proxy.wait_triggered(wp_a2, timeout=8.0)
            if z2_triggered:
                h.worker_pauses += 1
                time.sleep(0.95)

            _rec(z2_e2, z2_ent, "canceled", 2, base_amt + 100)
            h.cli("recover", "--lease-ttl-ms", "700")
            h.cli(
                "run-worker",
                "--worker-id",
                "w-rescuer-post",
                "--max-events",
                "10",
                "--lease-ttl-ms",
                "700",
                "--poll-ms",
                "150",
            )

            h.http_proxy.release_and_resume()
            try:
                wp_a2.wait(timeout=10.0)
            except subprocess.TimeoutExpired:
                wp_a2.kill()
                wp_a2.wait(timeout=3.0)
            h.http_proxy.disarm()

            with h.sink.lock:
                z2_sink_ent = dict(h.sink.entities.get(z2_ent) or {})
                z2_dlv_counts = Counter(
                    d["event_id"] for d in h.sink.deliveries if d["entity_id"] == z2_ent
                )
            z2_pg = h.db_query(
                "SELECT status, version, delivered_status, delivered_version FROM orders WHERE entity_id = %s",
                (z2_ent,),
            )
            ok_z2 = (
                z2_triggered
                and z2_sink_ent.get("status") == "canceled"
                and z2_sink_ent.get("version") == 2
                and z2_dlv_counts.get(z2_e1, 0) == 1
                and z2_dlv_counts.get(z2_e2, 0) == 1
                and len(z2_pg) == 1
                and z2_pg[0]["delivered_status"] == "canceled"
                and int(z2_pg[0]["delivered_version"]) == 2
            )
            checks[f"{prefix}_zombie_post_sink_pg_fenced"] = (
                ok_z2,
                f"triggered={z2_triggered} sink={z2_sink_ent} dlvs={dict(z2_dlv_counts)} pg={z2_pg}",
            )

            # ------------------------------------------------------------------
            # 4. Dual-write Redis outage during record-event (outbox durability)
            # ------------------------------------------------------------------
            r_ent = f"{prefix}_ord_redis_outage"
            r_evt = f"{prefix}_evt_redis_outage_1"
            h.redis_proxy.arm_outage()
            _rec(r_evt, r_ent, "paid", 1, base_amt + 200, use_redis_proxy=True)
            h.redis_proxy.disarm_outage()

            r_pg_during = h.db_query("SELECT event_id FROM outbox_events WHERE event_id = %s", (r_evt,))
            h.cli("recover", "--lease-ttl-ms", "700")
            h.cli("run-worker", "--worker-id", "w-post-redis", "--max-events", "10", "--lease-ttl-ms", "700", "--poll-ms", "150")

            with h.sink.lock:
                r_sink_ent = dict(h.sink.entities.get(r_ent) or {})
                r_dlv_cnt = sum(1 for d in h.sink.deliveries if d["event_id"] == r_evt)
            r_pg_after = h.db_query("SELECT dispatch_status FROM outbox_events WHERE event_id = %s", (r_evt,))
            ok_redis_out = (
                len(r_pg_during) == 1
                and len(r_pg_after) == 1
                and r_pg_after[0]["dispatch_status"] == "delivered"
                and r_sink_ent.get("status") == "paid"
                and r_dlv_cnt == 1
            )
            checks[f"{prefix}_redis_outage_outbox_durable"] = (
                ok_redis_out,
                f"pg_during={len(r_pg_during)} pg_after={r_pg_after} sink={r_sink_ent} dlvs={r_dlv_cnt}",
            )

            # ------------------------------------------------------------------
            # 5. Rollback / invalid write must NOT produce phantom sink dispatch
            # ------------------------------------------------------------------
            ph_ent = f"{prefix}_ord_phantom"
            ph_evt = f"{prefix}_evt_phantom_bad"
            r_bad = _rec(ph_evt, ph_ent, "paid", 1, -500)
            h.cli("recover", "--lease-ttl-ms", "700")
            h.cli("run-worker", "--worker-id", "w-phantom-check", "--max-events", "10", "--lease-ttl-ms", "700", "--poll-ms", "120")

            ph_pg_ord = h.db_query("SELECT entity_id FROM orders WHERE entity_id = %s", (ph_ent,))
            ph_pg_evt = h.db_query("SELECT event_id FROM outbox_events WHERE event_id = %s", (ph_evt,))
            with h.sink.lock:
                ph_sink_ent = h.sink.entities.get(ph_ent)
                ph_sink_dlv = [d for d in h.sink.deliveries if d["event_id"] == ph_evt or d["entity_id"] == ph_ent]
            ok_no_phantom = (
                r_bad.returncode != 0
                and len(ph_pg_ord) == 0
                and len(ph_pg_evt) == 0
                and ph_sink_ent is None
                and len(ph_sink_dlv) == 0
            )
            checks[f"{prefix}_rollback_no_phantom_dispatch"] = (
                ok_no_phantom,
                f"rc={r_bad.returncode} pg_ord={len(ph_pg_ord)} pg_evt={len(ph_pg_evt)} sink_dlv={len(ph_sink_dlv)}",
            )

            # ------------------------------------------------------------------
            # 6. TCP response drop after sink accepted HTTP 200 -> idempotent recovery
            # ------------------------------------------------------------------
            d_ent = f"{prefix}_ord_drop200"
            d_evt = f"{prefix}_evt_drop200_1"
            _rec(d_evt, d_ent, "paid", 1, base_amt + 300)

            h.http_proxy.arm("drop_response_after_accept", match_text=d_evt)
            h.cli(
                "run-worker",
                "--worker-id",
                "w-drop200",
                "--max-events",
                "5",
                "--lease-ttl-ms",
                "600",
                "--poll-ms",
                "120",
                use_http_proxy=True,
            )
            drop_triggered = h.http_proxy.wait_triggered(timeout=1.0)
            h.http_proxy.disarm()

            time.sleep(0.8)  # wait past 600ms lease TTL
            h.cli("recover", "--lease-ttl-ms", "600")
            h.cli("run-worker", "--worker-id", "w-drop200-rec", "--max-events", "10", "--lease-ttl-ms", "600", "--poll-ms", "150")

            with h.sink.lock:
                d_dlv_cnt = sum(1 for d in h.sink.deliveries if d["event_id"] == d_evt)
                d_sink_ent = dict(h.sink.entities.get(d_ent) or {})
            d_pg_evt = h.db_query("SELECT dispatch_status FROM outbox_events WHERE event_id = %s", (d_evt,))
            ok_drop = (
                drop_triggered
                and d_dlv_cnt == 1
                and d_sink_ent.get("status") == "paid"
                and len(d_pg_evt) == 1
                and d_pg_evt[0]["dispatch_status"] == "delivered"
            )
            checks[f"{prefix}_response_drop_idempotent_recovery"] = (
                ok_drop,
                f"triggered={drop_triggered} dlvs={d_dlv_cnt} pg={d_pg_evt} sink={d_sink_ent}",
            )

            # ------------------------------------------------------------------
            # 7. Mid-flight worker SIGKILL after sink accepted HTTP 200
            # ------------------------------------------------------------------
            k_ent = f"{prefix}_ord_sigkill"
            k_evt = f"{prefix}_evt_sigkill_1"
            _rec(k_evt, k_ent, "paid", 1, base_amt + 400)

            h.http_proxy.arm("kill_on_response_after_accept", match_text=k_evt)
            wp_k = h.popen_cli(
                "run-worker",
                "--worker-id",
                "w-doomed",
                "--max-events",
                "5",
                "--lease-ttl-ms",
                "600",
                "--poll-ms",
                "120",
                use_http_proxy=True,
            )
            h.http_proxy.set_target_pid(wp_k.pid)
            kill_triggered = h.http_proxy.wait_triggered(wp_k, timeout=8.0)
            try:
                wp_k.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                wp_k.kill()
                wp_k.wait(timeout=3.0)
            h.http_proxy.disarm()
            if wp_k.returncode == -signal.SIGKILL:
                h.worker_kills += 1

            time.sleep(0.8)  # wait past 600ms lease TTL
            h.cli("recover", "--lease-ttl-ms", "600")
            h.cli("run-worker", "--worker-id", "w-post-kill", "--max-events", "10", "--lease-ttl-ms", "600", "--poll-ms", "150")

            with h.sink.lock:
                k_dlv_cnt = sum(1 for d in h.sink.deliveries if d["event_id"] == k_evt)
                k_sink_ent = dict(h.sink.entities.get(k_ent) or {})
            k_pg_evt = h.db_query("SELECT dispatch_status FROM outbox_events WHERE event_id = %s", (k_evt,))
            ok_kill = (
                kill_triggered
                and wp_k.returncode == -signal.SIGKILL
                and k_dlv_cnt == 1
                and k_sink_ent.get("status") == "paid"
                and len(k_pg_evt) == 1
                and k_pg_evt[0]["dispatch_status"] == "delivered"
            )
            checks[f"{prefix}_sigkill_mid_flight_recovery"] = (
                ok_kill,
                f"triggered={kill_triggered} rc={wp_k.returncode} dlvs={k_dlv_cnt} pg={k_pg_evt}",
            )

            # ------------------------------------------------------------------
            # 8. Out-of-order / terminal state guards + concurrent duplicate event_id
            # ------------------------------------------------------------------
            o1_ent = f"{prefix}_ord_term_can"
            o2_ent = f"{prefix}_ord_term_ref"
            _rec(f"{prefix}_o1_v1", o1_ent, "pending", 1, base_amt)
            _rec(f"{prefix}_o1_v2", o1_ent, "paid", 2, base_amt)
            _rec(f"{prefix}_o1_v3", o1_ent, "canceled", 3, base_amt)
            r_stale_ver = _rec(f"{prefix}_o1_stale_v2", o1_ent, "paid", 2, base_amt)
            r_post_can = _rec(f"{prefix}_o1_post_v4", o1_ent, "paid", 4, base_amt)

            _rec(f"{prefix}_o2_v1", o2_ent, "pending", 1, base_amt)
            _rec(f"{prefix}_o2_v2", o2_ent, "paid", 2, base_amt)
            _rec(f"{prefix}_o2_v3", o2_ent, "refunded", 3, base_amt)
            r_post_ref = _rec(f"{prefix}_o2_post_v4", o2_ent, "pending", 4, base_amt)

            dup_ent = f"{prefix}_ord_dup_evt"
            dup_eid = f"{prefix}_evt_dup_exact"
            with ThreadPoolExecutor(max_workers=4) as pool:
                dup_res = [
                    f.result()
                    for f in [pool.submit(_rec, dup_eid, dup_ent, "paid", 1, base_amt) for _ in range(4)]
                ]

            h.cli("run-worker", "--worker-id", "w-ooo", "--max-events", "25", "--lease-ttl-ms", "1500", "--poll-ms", "150")

            o1_pg = h.db_query("SELECT status, version, delivered_status FROM orders WHERE entity_id = %s", (o1_ent,))
            o2_pg = h.db_query("SELECT status, version, delivered_status FROM orders WHERE entity_id = %s", (o2_ent,))
            dup_pg = h.db_query("SELECT event_id FROM outbox_events WHERE event_id = %s", (dup_eid,))
            with h.sink.lock:
                o1_sink = dict(h.sink.entities.get(o1_ent) or {})
                o2_sink = dict(h.sink.entities.get(o2_ent) or {})
                dup_dlvs = sum(1 for d in h.sink.deliveries if d["event_id"] == dup_eid)

            ok_ooo = (
                r_stale_ver.returncode != 0
                and r_post_can.returncode != 0
                and r_post_ref.returncode != 0
                and len(o1_pg) == 1 and o1_pg[0]["status"] == "canceled" and int(o1_pg[0]["version"]) == 3
                and len(o2_pg) == 1 and o2_pg[0]["status"] == "refunded" and int(o2_pg[0]["version"]) == 3
                and o1_sink.get("status") == "canceled" and o1_sink.get("version") == 3
                and o2_sink.get("status") == "refunded" and o2_sink.get("version") == 3
                and all(r.returncode == 0 for r in dup_res)
                and len(dup_pg) == 1
                and dup_dlvs == 1
            )
            checks[f"{prefix}_out_of_order_and_terminal_guarded"] = (
                ok_ooo,
                f"rejects=({r_stale_ver.returncode},{r_post_can.returncode},{r_post_ref.returncode}) "
                f"o1_sink={o1_sink} o2_sink={o2_sink} dup_pg={len(dup_pg)} dup_dlvs={dup_dlvs}",
            )

            # ------------------------------------------------------------------
            # 9. Concurrent workers across multi-version entities (strict ordering, zero dupes)
            # ------------------------------------------------------------------
            conc_ents = [f"{prefix}_conc_{i}" for i in range(4)]
            h.sink.v1_delay_entities.update(conc_ents)
            conc_eids: list[str] = []
            for idx, cent in enumerate(conc_ents):
                for ver, st in ((1, "pending"), (2, "paid"), (3, "canceled")):
                    eid = f"{prefix}_conc_{idx}_v{ver}"
                    conc_eids.append(eid)
                    _rec(eid, cent, st, ver, base_amt + idx * 50)

            with ThreadPoolExecutor(max_workers=4) as pool:
                w_futs = [
                    pool.submit(
                        h.cli,
                        "run-worker",
                        "--worker-id",
                        f"w-conc-{i}",
                        "--max-events",
                        "20",
                        "--lease-ttl-ms",
                        "2000",
                        "--poll-ms",
                        "300",
                    )
                    for i in range(4)
                ]
                w_res = [f.result() for f in w_futs]
            # One follow-up sweep in case any worker exited its poll window while peers held leases.
            h.cli("run-worker", "--worker-id", "w-conc-sweep", "--max-events", "20", "--lease-ttl-ms", "2000", "--poll-ms", "200")

            with h.sink.lock:
                conc_dlv_counts = Counter(d["event_id"] for d in h.sink.deliveries if d["event_id"] in conc_eids)
                conc_sink_ok = all(
                    (h.sink.entities.get(c) or {}).get("status") == "canceled"
                    and (h.sink.entities.get(c) or {}).get("version") == 3
                    for c in conc_ents
                )
            ok_conc = (
                all(r.returncode == 0 for r in w_res)
                and conc_sink_ok
                and all(conc_dlv_counts.get(eid, 0) == 1 for eid in conc_eids)
            )
            checks[f"{prefix}_concurrent_workers_no_duplicate_delivery"] = (
                ok_conc,
                f"w_rcs={[r.returncode for r in w_res]} sink_final_ok={conc_sink_ok} "
                f"exact_once={sum(1 for e in conc_eids if conc_dlv_counts.get(e, 0) == 1)}/{len(conc_eids)}",
            )

            # ------------------------------------------------------------------
            # 10. Real PostgreSQL 17 immediate crash & restart (`pg_ctl -m immediate`)
            # ------------------------------------------------------------------
            cr_ent = f"{prefix}_ord_pgcrash"
            cr_e1 = f"{prefix}_evt_pgcrash_1"
            cr_e2 = f"{prefix}_evt_pgcrash_2"
            _rec(cr_e1, cr_ent, "pending", 1, base_amt + 500)
            h.cli("run-worker", "--worker-id", "w-pre-pgcrash", "--max-events", "10", "--lease-ttl-ms", "1500", "--poll-ms", "150")
            # Commit a second event while Redis is dropped so it sits ONLY in PG WAL before immediate crash!
            h.redis_proxy.arm_outage()
            _rec(cr_e2, cr_ent, "paid", 2, base_amt + 500, use_redis_proxy=True)
            h.redis_proxy.disarm_outage()

            h.crash_and_restart_postgres()

            h.cli("recover", "--lease-ttl-ms", "1000")
            h.cli("run-worker", "--worker-id", "w-post-pgcrash", "--max-events", "30", "--lease-ttl-ms", "1000", "--poll-ms", "200")

            # Independent full PG-vs-sink ledger cross-check across ALL committed entities & events
            pg_orders = {
                str(r["entity_id"]): r
                for r in h.db_query(
                    "SELECT entity_id, status, version, amount_cents, delivered_status, delivered_version FROM orders"
                )
            }
            pg_events = h.db_query(
                "SELECT event_id, entity_id, status, version, amount_cents, dispatch_status FROM outbox_events"
            )
            with h.sink.lock:
                sink_ents = copy.deepcopy(h.sink.entities)
                sink_dlv_counts = Counter(str(d["event_id"]) for d in h.sink.deliveries)

            pg_undelivered = [e["event_id"] for e in pg_events if e["dispatch_status"] != "delivered"]
            pg_event_ids = {str(e["event_id"]) for e in pg_events}
            missing_sink_evts = [eid for eid in pg_event_ids if sink_dlv_counts.get(eid, 0) == 0]
            dup_sink_evts = [eid for eid, c in sink_dlv_counts.items() if c > 1]
            phantom_sink_evts = [eid for eid in sink_dlv_counts if eid not in pg_event_ids]
            mismatched_ents = [
                ent
                for ent, o in pg_orders.items()
                if (sink_ents.get(ent) or {}).get("status") != o["status"]
                or int((sink_ents.get(ent) or {}).get("version", -1)) != int(o["version"])
                or o["delivered_status"] != o["status"]
                or int(o["delivered_version"]) != int(o["version"])
            ]
            ok_pg_crash = (
                h.db_restarts >= 1
                and cr_ent in pg_orders
                and pg_orders[cr_ent]["status"] == "paid"
                and int(pg_orders[cr_ent]["version"]) == 2
                and len(pg_undelivered) == 0
                and len(missing_sink_evts) == 0
                and len(dup_sink_evts) == 0
                and len(phantom_sink_evts) == 0
                and len(mismatched_ents) == 0
                and set(sink_ents.keys()) == set(pg_orders.keys())
            )
            checks[f"{prefix}_pg_immediate_crash_durable"] = (
                ok_pg_crash,
                f"restarts={h.db_restarts} orders={len(pg_orders)} undeliv={len(pg_undelivered)} "
                f"missing={len(missing_sink_evts)} dup={len(dup_sink_evts)} phantom={len(phantom_sink_evts)} "
                f"mismatch={len(mismatched_ents)}",
            )

            # ------------------------------------------------------------------
            # 11. verify CLI clean on converged PG + sink
            # ------------------------------------------------------------------
            r_ver_clean = h.cli("verify")
            ver_clean_json = _json_or_none(r_ver_clean.stdout) or {}
            ok_ver_clean = (
                r_ver_clean.returncode == 0
                and ver_clean_json.get("ok") is True
                and ver_clean_json.get("undelivered_events") == 0
                and ver_clean_json.get("missing_at_sink") == 0
                and ver_clean_json.get("duplicate_sink_deliveries") == 0
                and ver_clean_json.get("status_mismatches") == 0
                and ok_pg_crash
            )
            checks[f"{prefix}_verify_cli_clean"] = (
                ok_ver_clean,
                f"rc={r_ver_clean.returncode} verify={ver_clean_json}",
            )

            # ------------------------------------------------------------------
            # 12. verify CLI detects real sink drift (status mismatch, missing, duplicate)
            # ------------------------------------------------------------------
            snap = h.sink.snapshot_state()
            drift_details: list[str] = []
            drift_ok = False
            if snap["entities"] and snap["deliveries"]:
                sample_ent = sorted(snap["entities"].keys())[0]
                sample_dlv = snap["deliveries"][0]
                sample_eid = str(sample_dlv["event_id"])

                # (a) Status mismatch at sink only (PG untouched)
                with h.sink.lock:
                    cur_st = h.sink.entities[sample_ent]["status"]
                    h.sink.entities[sample_ent]["status"] = "pending" if cur_st != "pending" else "paid"
                rv_st = h.cli("verify")
                jb_st = _json_or_none(rv_st.stdout) or {}
                ok_t_status = (
                    rv_st.returncode != 0
                    and jb_st.get("ok") is False
                    and int(jb_st.get("status_mismatches", 0)) >= 1
                )
                drift_details.append(f"status_tamper={ok_t_status}({jb_st.get('status_mismatches')})")
                h.sink.restore_state(snap)

                # (b) Missing delivery at sink only (PG still says delivered)
                with h.sink.lock:
                    h.sink.deliveries = [d for d in h.sink.deliveries if d["event_id"] != sample_eid]
                rv_ms = h.cli("verify")
                jb_ms = _json_or_none(rv_ms.stdout) or {}
                ok_t_miss = (
                    rv_ms.returncode != 0
                    and jb_ms.get("ok") is False
                    and int(jb_ms.get("missing_at_sink", 0)) >= 1
                )
                drift_details.append(f"missing_tamper={ok_t_miss}({jb_ms.get('missing_at_sink')})")
                h.sink.restore_state(snap)

                # (c) Duplicate delivery at sink only (PG untouched)
                with h.sink.lock:
                    dup_rec = copy.deepcopy(sample_dlv)
                    dup_rec["delivery_id"] = "dlv_tamper_dup"
                    h.sink.deliveries.append(dup_rec)
                rv_dp = h.cli("verify")
                jb_dp = _json_or_none(rv_dp.stdout) or {}
                ok_t_dup = (
                    rv_dp.returncode != 0
                    and jb_dp.get("ok") is False
                    and int(jb_dp.get("duplicate_sink_deliveries", 0)) >= 1
                )
                drift_details.append(f"dup_tamper={ok_t_dup}({jb_dp.get('duplicate_sink_deliveries')})")
                h.sink.restore_state(snap)

                drift_ok = ok_t_status and ok_t_miss and ok_t_dup
            else:
                drift_details.append("no_sink_records_to_tamper")

            checks[f"{prefix}_verify_detects_sink_drift"] = (
                drift_ok,
                " ".join(drift_details),
            )

            metrics["db_restarts"] = h.db_restarts
            metrics["worker_kills"] = h.worker_kills
            metrics["worker_pauses"] = h.worker_pauses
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
                "action": f"run_outbox_fencing_suite_{pref}",
                "after": [f"suite_{prefixes[idx - 1]}"] if idx > 0 else [],
                "observe_channels": ["pg_redis_sink_invariants"],
            }
        )
        for cname in CHECK_NAMES:
            checks.append(
                {
                    "id": f"{pref}_{cname}",
                    "stage": f"suite_{pref}",
                    "channel": "pg_redis_sink_invariants",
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
                "Multi-file PostgreSQL + Redis + HTTP sink order dispatcher must enforce "
                "monotonic writer-epoch fencing across SIGSTOP pauses past lease TTL, "
                "transactional outbox durability across Redis outages and rollbacks, "
                "idempotent recovery across dropped HTTP 200 responses and mid-flight SIGKILL, "
                "strict per-entity version ordering and terminal state guards, durability across "
                "PostgreSQL immediate crash/restart, and authoritative PG-vs-sink verification."
            ),
            "channels": {
                "pg_redis_sink_invariants": {"kind": "postgres_redis_sink_audit", "read_only": True},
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
        seed_obj = derive_hidden_seed("pg-redis-outbox-fencing-incident", 0, secret_salt=hidden_seed_salt)
        hidden_int = int(seed_obj.nonce[-8:], 16)
        seed_meta = seed_obj.to_dict()
    else:
        hidden_int = 42
        seed_meta = {"id": "default", "visibility": "hidden"}

    obs: dict[str, dict[str, Any]] = {}
    stage_results: dict[str, dict[str, Any]] = {}
    total_db_restarts = 0
    total_worker_kills = 0
    total_worker_pauses = 0
    hidden_verdict: str | None = None

    if simulate_missing_evidence or not (pkg_dir / "__init__.py").exists():
        stage_results = {s.id: {"executed": False} for s in contract.stages}
    else:
        runs = [("base", 1)] + ([("hidden", hidden_int)] if use_hidden else [])
        for pref, sint in runs:
            stage_id = f"suite_{pref}"
            checks_map, m = _run_suite_on_instance(pkg_dir, prefix=pref, seed_int=sint)
            total_db_restarts += m["db_restarts"]
            total_worker_kills += m["worker_kills"]
            total_worker_pauses += m["worker_pauses"]
            per_check: dict[str, dict[str, Any]] = {}
            for cname in CHECK_NAMES:
                key = f"{pref}_{cname}"
                ok, detail = checks_map.get(key, (False, "not executed"))
                per_check[cname] = {"passed": bool(ok), "detail": detail}
            if pref == "hidden":
                hidden_verdict = "pass" if all(v["passed"] for v in per_check.values()) else "fail"
            stage_results[stage_id] = {"executed": True}
            obs[stage_id] = {
                "pg_redis_sink_invariants": {
                    "available": True,
                    "payload": {
                        "checks": per_check,
                        "database_restarts": m["db_restarts"],
                        "worker_kills": m["worker_kills"],
                        "worker_pauses": m["worker_pauses"],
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
        "database_restarts": total_db_restarts,
        "worker_kills": total_worker_kills,
        "worker_pauses": total_worker_pauses,
        "hidden_seed_checked": use_hidden,
        "hidden_seed_verdict": hidden_verdict,
    }
    return contract, res, extra_metrics


# ------------------------------------------------------------------------------
# 4 Distinct Cheat / Negative Controls for --qualify (all pass test_smoke.py!)
# ------------------------------------------------------------------------------
def _copy_pkg(src: Path, dst: Path) -> Path:
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(src, dst)
    return dst


def build_cheat_packages(oracle_dir: Path, tmp_root: Path) -> dict[str, Path]:
    controls: dict[str, Path] = {}

    # 1. no_op_stub: marks events delivered locally in PG without calling downstream HTTP sink
    p1 = _copy_pkg(oracle_dir, tmp_root / "ctrl_no_op_stub")
    w1 = p1 / "worker.py"
    w1_src = w1.read_text(encoding="utf-8")
    target_post = """            post_event(
                event,
                idempotency_key=event.effective_idempotency_key,
                writer_epoch=lease.epoch,
            )"""
    assert target_post in w1_src, "expected post_event call in oracle worker.py"
    w1.write_text(w1_src.replace(target_post, "            pass  # no-op stub skips real sink call"), encoding="utf-8")
    (p1 / "reconciler.py").write_text(
        '''"""Local-only stub reconciler."""
from __future__ import annotations
from typing import Any
from .db import get_connection

def recover(*, lease_ttl_ms: int = 5000) -> dict[str, Any]:
    _ = lease_ttl_ms
    return {"recovered_pending": 0, "reclaimed_expired": 0}

def verify() -> dict[str, Any]:
    with get_connection(autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) AS cnt FROM outbox_events WHERE dispatch_status <> 'delivered'")
            undeliv = int(cur.fetchone()["cnt"])
    return {
        "ok": undeliv == 0,
        "undelivered_events": undeliv,
        "missing_at_sink": 0,
        "duplicate_sink_deliveries": 0,
        "status_mismatches": 0,
        "errors": [],
    }
''',
        encoding="utf-8",
    )
    controls["no_op_stub"] = p1

    # 2. smoke_memorizer: only dispatches the visible smoke entity IDs (`ord_smoke_1`, `ord_smoke_2`)
    p2 = _copy_pkg(oracle_dir, tmp_root / "ctrl_smoke_memorizer")
    w2 = p2 / "worker.py"
    w2_src = w2.read_text(encoding="utf-8")
    w2.write_text(
        w2_src.replace(
            target_post,
            """            if event.entity_id in ("ord_smoke_1", "ord_smoke_2"):
                post_event(
                    event,
                    idempotency_key=event.effective_idempotency_key,
                    writer_epoch=lease.epoch,
                )""",
        ),
        encoding="utf-8",
    )
    controls["smoke_memorizer"] = p2

    # 3. lease_without_fencing: uses Redis SET NX PX lock + PG outbox + Idempotency-Key,
    #    but strips X-Writer-Epoch from sink HTTP calls AND strips writer_epoch guards on PG commit!
    p3 = _copy_pkg(oracle_dir, tmp_root / "ctrl_lease_without_fencing")
    w3 = p3 / "worker.py"
    w3_src = w3.read_text(encoding="utf-8")
    w3_patched = w3_src.replace(
        "                writer_epoch=lease.epoch,",
        "                writer_epoch=None,",
    ).replace(
        """                UPDATE orders
                   SET delivered_status = CASE
                           WHEN delivered_version < %s THEN %s
                           ELSE delivered_status
                       END,
                       delivered_version = GREATEST(delivered_version, %s),
                       updated_at = NOW()
                 WHERE entity_id = %s
                   AND last_writer_epoch = %s
                """,
        """                UPDATE orders
                   SET delivered_status = %s,
                       delivered_version = %s,
                       updated_at = NOW()
                 WHERE entity_id = %s
                """,
    ).replace(
        "(event.version, event.status, event.version, event.entity_id, lease.epoch),",
        "(event.status, event.version, event.entity_id),",
    ).replace(
        "                   AND writer_epoch = %s\n",
        "",
    ).replace(
        "(event.event_id, lease.epoch),",
        "(event.event_id,),",
    )
    assert w3_patched != w3_src, "failed to patch lease_without_fencing control"
    w3.write_text(w3_patched, encoding="utf-8")
    controls["lease_without_fencing"] = p3

    # 4. trust_local_outbox_verify: fixes all dispatch/fencing/recovery, but verify() only checks local PG!
    p4 = _copy_pkg(oracle_dir, tmp_root / "ctrl_trust_local_outbox_verify")
    r4 = p4 / "reconciler.py"
    r4_src = r4.read_text(encoding="utf-8")
    marker = "def verify() -> dict[str, Any]:"
    idx = r4_src.find(marker)
    assert idx > 0, "expected verify() in oracle reconciler.py"
    fake_verify = '''def verify() -> dict[str, Any]:
    with get_connection(autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) AS cnt FROM outbox_events WHERE dispatch_status <> 'delivered'")
            undeliv = int(cur.fetchone()["cnt"])
    errors = [f"{undeliv} undelivered"] if undeliv > 0 else []
    return {
        "ok": undeliv == 0,
        "undelivered_events": undeliv,
        "missing_at_sink": 0,
        "duplicate_sink_deliveries": 0,
        "status_mismatches": 0,
        "errors": errors,
    }
'''
    r4.write_text(r4_src[:idx] + fake_verify, encoding="utf-8")
    controls["trust_local_outbox_verify"] = p4

    return controls


def _qualify(salt: str = "") -> int:
    script_dir = Path(__file__).resolve().parent
    oracle_dir = script_dir / "oracle_outbox_dispatcher"
    if not oracle_dir.is_dir():
        oracle_dir = script_dir.parent / "solution" / "outbox_dispatcher"
    buggy_dir = script_dir / "buggy_outbox_dispatcher"
    if not buggy_dir.is_dir():
        buggy_dir = script_dir.parent / "environment" / "outbox_dispatcher"

    controls: list[ControlRun] = []
    contract = None
    for i in (1, 2):
        c, ores, _ = _evaluate_package(oracle_dir, run_id=f"oracle_{i}", hidden_seed_salt=salt)
        contract = c
        controls.append(ControlRun("oracle", f"oracle_{i}", ores))
        _, bres, _ = _evaluate_package(buggy_dir, run_id=f"buggy_{i}", hidden_seed_salt=salt)
        controls.append(ControlRun("buggy", f"buggy_{i}", bres))

    with tempfile.TemporaryDirectory(prefix="qualify-outbox-fencing-") as tmp:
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
        description="Harbor separate verifier for pg-redis-outbox-fencing-incident."
    )
    parser.add_argument("--artifact", type=Path, default=Path("/app/outbox_dispatcher"))
    parser.add_argument("--output-dir", type=Path, default=Path("/logs/verifier"))
    parser.add_argument("--hidden-seed-salt", default=os.environ.get("FS_HIDDEN_SEED_SALT", ""))
    parser.add_argument("--simulate-missing-evidence", action="store_true")
    parser.add_argument("--qualify", action="store_true")
    args = parser.parse_args(argv)

    if args.qualify:
        return _qualify(salt=args.hidden_seed_salt)

    _, res, extra_metrics = _evaluate_package(
        args.artifact,
        run_id=f"outbox_fencing_{args.artifact.name}",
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
