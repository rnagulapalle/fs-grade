#!/usr/bin/env python3
"""Separate-container Harbor 0.28.0 verifier for `raft-replicated-kv-incident`.

Pure-Python (zero PostgreSQL, zero SQLite, zero Redis) 5-node Raft replicated KV
cluster verifier communicating over real TCP sockets through a verifier-controlled
asymmetric fault-router proxy.

Exercises 12 invariants (24 total checks across deterministic `base` + HMAC `hidden`
stages, 0 LLM tokens):
  1. cluster_boot_election_and_replication
  2. leader_sigkill_failover_durability
  3. partition_minority_stale_read_rejected
  4. asymmetric_partition_split_brain_safety
  5. figure8_previous_term_commit_safety
  6. client_idempotent_retry_across_failover
  7. crash_restart_no_double_vote_same_term
  8. conflicting_suffix_truncation_convergence
  9. log_compaction_and_lagging_follower_snapshot_catchup
 10. client_dedup_survives_snapshot_compaction
 11. concurrent_clients_under_churn
 12. audit_cli_clean_and_detects_drift_and_corruption
"""
from __future__ import annotations

import argparse
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import select
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any
from urllib.parse import quote, urlparse
import zlib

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

CONTRACT_ID = "raft_replicated_kv_incident_v1"

CHECK_NAMES = (
    "cluster_boot_election_and_replication",
    "leader_sigkill_failover_durability",
    "partition_minority_stale_read_rejected",
    "asymmetric_partition_split_brain_safety",
    "figure8_previous_term_commit_safety",
    "client_idempotent_retry_across_failover",
    "crash_restart_no_double_vote_same_term",
    "conflicting_suffix_truncation_convergence",
    "log_compaction_and_lagging_follower_snapshot_catchup",
    "client_dedup_survives_snapshot_compaction",
    "concurrent_clients_under_churn",
    "audit_cli_clean_and_detects_drift_and_corruption",
)

NODE_IDS = ("node-1", "node-2", "node-3", "node-4", "node-5")

# ------------------------------------------------------------------------------
# Independent Verifier Disk Format Inspector (zero imports from candidate code!)
# ------------------------------------------------------------------------------
WAL_MAGIC = b"RFW1"
WAL_HEADER_STRUCT = struct.Struct(">4sQQII")
WAL_CRC_STRUCT = struct.Struct(">I")


def _crc32(data: bytes | memoryview) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF


def _canonical_json_bytes(obj: Any) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")


def _inspect_wal_independent(path: Path) -> tuple[bool, list[dict[str, Any]], str]:
    if not path.is_file():
        return False, [], f"missing {path.name}"
    data = path.read_bytes()
    entries: list[dict[str, Any]] = []
    pos = 0
    total = len(data)
    hsize = WAL_HEADER_STRUCT.size
    csize = WAL_CRC_STRUCT.size
    while pos < total:
        if total - pos < hsize:
            return False, entries, f"truncated header at {pos}"
        magic, index, term, flags, plen = WAL_HEADER_STRUCT.unpack_from(data, pos)
        if magic != WAL_MAGIC or flags != 0:
            return False, entries, f"bad header magic={magic!r} flags={flags} at {pos}"
        end = pos + hsize + plen + csize
        if end > total:
            return False, entries, f"truncated frame at {pos}"
        body_end = pos + hsize + plen
        stored_crc = WAL_CRC_STRUCT.unpack_from(data, body_end)[0]
        calc_crc = _crc32(memoryview(data)[pos:body_end])
        if stored_crc != calc_crc:
            return False, entries, f"crc mismatch at index={index}: {stored_crc:#x} != {calc_crc:#x}"
        try:
            cmd = json.loads(data[pos + hsize : body_end].decode("utf-8"))
        except Exception as exc:
            return False, entries, f"bad json at {pos}: {exc}"
        entries.append({"index": index, "term": term, "command": cmd})
        pos = end
    return True, entries, "ok"


def _inspect_snapshot_independent(path: Path) -> tuple[bool, dict[str, Any] | None, str]:
    if not path.is_file():
        return False, None, f"missing {path.name}"
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        core = {
            "last_included_index": int(data["last_included_index"]),
            "last_included_term": int(data["last_included_term"]),
            "kv": {
                str(k): {"value": str(v["value"]), "version": int(v["version"])}
                for k, v in sorted(data["kv"].items())
            },
            "sessions": {str(rid): dict(res) for rid, res in sorted(data["sessions"].items())},
        }
        stored_crc = int(data["crc32"])
    except Exception as exc:
        return False, None, f"malformed snapshot: {exc}"
    calc_crc = _crc32(_canonical_json_bytes(core))
    if stored_crc != calc_crc:
        return False, None, f"snapshot crc mismatch: {stored_crc:#x} != {calc_crc:#x}"
    return True, data, "ok"


# ------------------------------------------------------------------------------
# Bounded Process & Socket Utilities
# ------------------------------------------------------------------------------
def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _readline_with_timeout(fd: int, timeout_sec: float) -> tuple[bool, str]:
    """Read one newline-terminated line from a file descriptor with strict timeout."""
    deadline = time.monotonic() + timeout_sec
    buf = bytearray()
    while True:
        rem = deadline - time.monotonic()
        if rem <= 0:
            return False, buf.decode("utf-8", errors="replace")
        ready, _, _ = select.select([fd], [], [], min(0.05, rem))
        if not ready:
            continue
        chunk = os.read(fd, 1)
        if not chunk:
            return True, buf.decode("utf-8", errors="replace")
        buf.extend(chunk)
        if chunk == b"\n":
            return True, buf.decode("utf-8", errors="replace")


def _kill_and_reap(proc: subprocess.Popen[Any] | None, *, sig: int = signal.SIGKILL) -> None:
    if proc is None:
        return
    try:
        if proc.poll() is None:
            proc.send_signal(sig)
    except OSError:
        pass
    try:
        proc.wait(timeout=3.0)
    except subprocess.TimeoutExpired:
        try:
            proc.kill()
            proc.wait(timeout=2.0)
        except Exception:
            pass
    for stream in (proc.stdout, proc.stderr, proc.stdin):
        if stream is not None:
            try:
                stream.close()
            except Exception:
                pass


def _http_json(
    base_url: str,
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
    *,
    headers: dict[str, str] | None = None,
    timeout: float = 1.5,
) -> tuple[int, dict[str, Any]]:
    parsed = urlparse(base_url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 80
    body_bytes: bytes | None = None
    req_headers = {"Connection": "close"}
    if headers:
        req_headers.update(headers)
    if payload is not None:
        body_bytes = json.dumps(payload, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
        req_headers["Content-Type"] = "application/json"
        req_headers["Content-Length"] = str(len(body_bytes))

    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    try:
        conn.request(method.upper(), path, body=body_bytes, headers=req_headers)
        resp = conn.getresponse()
        raw = resp.read()
        status = int(resp.status)
        if not raw:
            return status, {}
        try:
            dec = json.loads(raw.decode("utf-8"))
        except Exception:
            return status, {"ok": False, "raw": raw.decode("utf-8", errors="replace")}
        return status, dec if isinstance(dec, dict) else {"ok": True, "data": dec}
    except Exception as exc:
        return 0, {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _safe_suite_checks(pkg_dir: Path, *, prefix: str, seed_int: int) -> tuple[dict[str, tuple[bool, str]], dict[str, Any]]:
    """Run the 12-check suite and convert unexpected harness crashes into check failures."""
    try:
        return _run_suite_on_instance(pkg_dir, prefix=prefix, seed_int=seed_int)
    except Exception as exc:
        detail = f"harness_exception:{type(exc).__name__}: {exc}"
        checks = {f"{prefix}_{cname}": (False, detail) for cname in CHECK_NAMES}
        return checks, {"sigkill_injections": 0}


def _safe_http_json(
    base_url: str,
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
    *,
    headers: dict[str, str] | None = None,
    timeout: float = 1.5,
) -> tuple[int, dict[str, Any]]:
    try:
        return _http_json(base_url, method, path, payload, headers=headers, timeout=timeout)
    except Exception as exc:
        return -1, {"ok": False, "error": str(exc)}


# ------------------------------------------------------------------------------
# Multi-Peer Asymmetric TCP/HTTP Fault-Router Proxy
# ------------------------------------------------------------------------------
class _QuietServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True
    request_queue_size = 64

    def handle_error(self, request: Any, client_address: Any) -> None:
        return


class FaultRouterProxy:
    """Real TCP/HTTP proxy with per-(src, dst) listeners for asymmetric fault injection."""

    def __init__(self, node_ids: tuple[str, ...], real_ports: dict[str, int]) -> None:
        self.node_ids = node_ids
        self.real_ports = dict(real_ports)
        self._lock = threading.Lock()
        self._blocked_links: set[tuple[str, str]] = set()
        self._blocked_rpcs: set[tuple[str, str, str]] = set()
        self._delays_ms: dict[tuple[str, str], int] = {}
        self.proxy_ports: dict[tuple[str, str], int] = {}
        self._servers: list[_QuietServer] = []
        self._threads: list[threading.Thread] = []

    def start(self) -> None:
        for src in self.node_ids:
            for dst in self.node_ids:
                if src == dst:
                    continue
                port = _free_port()
                self.proxy_ports[(src, dst)] = port
                srv = self._make_pair_server(src, dst, port)
                self._servers.append(srv)
                th = threading.Thread(
                    target=srv.serve_forever,
                    kwargs={"poll_interval": 0.02},
                    daemon=True,
                )
                th.start()
                self._threads.append(th)

    def stop(self) -> None:
        def _shut(srv: _QuietServer) -> None:
            try:
                srv.shutdown()
            except Exception:
                pass
            try:
                srv.server_close()
            except Exception:
                pass

        stop_threads = [threading.Thread(target=_shut, args=(srv,), daemon=True) for srv in self._servers]
        for th in stop_threads:
            th.start()
        for th in stop_threads:
            th.join(timeout=0.5)
        for th in self._threads:
            th.join(timeout=0.3)

    def peer_arg_for(self, src: str) -> str:
        parts = []
        for dst in self.node_ids:
            if dst == src:
                parts.append(f"{dst}=http://127.0.0.1:{self.real_ports[dst]}")
            else:
                parts.append(f"{dst}=http://127.0.0.1:{self.proxy_ports[(src, dst)]}")
        return ",".join(parts)

    def heal_all(self) -> None:
        with self._lock:
            self._blocked_links.clear()
            self._blocked_rpcs.clear()
            self._delays_ms.clear()

    def block_one_way(self, src: str, dst: str) -> None:
        with self._lock:
            self._blocked_links.add((src, dst))

    def allow_one_way(self, src: str, dst: str) -> None:
        with self._lock:
            self._blocked_links.discard((src, dst))

    def block_rpc(self, src: str, dst: str, path_prefix: str) -> None:
        with self._lock:
            self._blocked_rpcs.add((src, dst, path_prefix))

    def clear_rpc_blocks(self) -> None:
        with self._lock:
            self._blocked_rpcs.clear()

    def partition(self, group_a: set[str], group_b: set[str]) -> None:
        with self._lock:
            for a in group_a:
                for b in group_b:
                    self._blocked_links.add((a, b))
                    self._blocked_links.add((b, a))

    def isolate(self, subset: set[str]) -> None:
        others = set(self.node_ids) - subset
        self.partition(subset, others)

    def _should_block(self, src: str, dst: str, path: str) -> tuple[bool, int]:
        with self._lock:
            if (src, dst) in self._blocked_links:
                return True, 0
            for bsrc, bdst, pref in self._blocked_rpcs:
                if bsrc == src and bdst == dst and path.startswith(pref):
                    return True, 0
            return False, self._delays_ms.get((src, dst), 0)

    def _make_pair_server(self, src: str, dst: str, listen_port: int) -> _QuietServer:
        router = self
        target_port = self.real_ports[dst]

        class PairHandler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: Any) -> None:
                return

            def _forward(self) -> None:
                blocked, delay_ms = router._should_block(src, dst, self.path)
                length = int(self.headers.get("Content-Length", "0") or "0")
                body = self.rfile.read(length) if length > 0 else b""
                if blocked:
                    # Drop immediately with 503 so peer fails fast without stalling verifier
                    raw = b'{"ok":false,"error":"link_partitioned"}'
                    self.send_response(503)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(raw)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(raw)
                    return

                if delay_ms > 0:
                    time.sleep(delay_ms / 1000.0)

                conn = http.client.HTTPConnection("127.0.0.1", target_port, timeout=0.6)
                try:
                    fwd_headers = {"Connection": "close"}
                    if "Content-Type" in self.headers:
                        fwd_headers["Content-Type"] = self.headers["Content-Type"]
                    if body:
                        fwd_headers["Content-Length"] = str(len(body))
                    conn.request(self.command, self.path, body=body if body else None, headers=fwd_headers)
                    resp = conn.getresponse()
                    resp_body = resp.read()
                    self.send_response(resp.status)
                    self.send_header("Content-Type", resp.getheader("Content-Type", "application/json"))
                    self.send_header("Content-Length", str(len(resp_body)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(resp_body)
                except Exception:
                    raw = b'{"ok":false,"error":"peer_unreachable"}'
                    try:
                        self.send_response(502)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(raw)))
                        self.send_header("Connection", "close")
                        self.end_headers()
                        self.wfile.write(raw)
                    except Exception:
                        pass
                finally:
                    try:
                        conn.close()
                    except Exception:
                        pass

            def do_POST(self) -> None:
                self._forward()

            def do_GET(self) -> None:
                self._forward()

            def do_PUT(self) -> None:
                self._forward()

            def do_DELETE(self) -> None:
                self._forward()

        srv = _QuietServer(("127.0.0.1", listen_port), PairHandler)
        srv.timeout = 0.2
        return srv


class ClientDropAfterCommitProxy:
    """Forwards client request to target leader, waits for 200 commit, then drops reply."""

    def __init__(self, target_url: str) -> None:
        parsed = urlparse(target_url)
        self.target_host = parsed.hostname or "127.0.0.1"
        self.target_port = parsed.port or 80
        self.port = 0
        self.url = ""
        self.captured: list[tuple[int, dict[str, Any]]] = []
        self._drop_next = False
        self._lock = threading.Lock()
        self._server: _QuietServer | None = None
        self._thread: threading.Thread | None = None

    def arm_drop_next(self) -> None:
        with self._lock:
            self._drop_next = True

    def start(self) -> None:
        proxy = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: Any) -> None:
                return

            def _handle(self) -> None:
                length = int(self.headers.get("Content-Length", "0") or "0")
                body = self.rfile.read(length) if length > 0 else b""
                conn = http.client.HTTPConnection(proxy.target_host, proxy.target_port, timeout=3.0)
                try:
                    fwd_headers = {"Connection": "close"}
                    for h in ("Content-Type", "X-Request-Id"):
                        if h in self.headers:
                            fwd_headers[h] = self.headers[h]
                    if body:
                        fwd_headers["Content-Length"] = str(len(body))
                    conn.request(self.command, self.path, body=body if body else None, headers=fwd_headers)
                    resp = conn.getresponse()
                    raw = resp.read()
                    try:
                        decoded = json.loads(raw.decode("utf-8")) if raw else {}
                    except Exception:
                        decoded = {}
                    with proxy._lock:
                        proxy.captured.append((resp.status, decoded))
                        should_drop = proxy._drop_next and resp.status == 200
                        if should_drop:
                            proxy._drop_next = False
                    if should_drop:
                        err_raw = b'{"ok":false,"error":"dropped_after_commit"}'
                        self.send_response(502)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(err_raw)))
                        self.send_header("Connection", "close")
                        self.end_headers()
                        self.wfile.write(err_raw)
                        return
                    self.send_response(resp.status)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(raw)))
                    self.send_header("Connection", "close")
                    self.end_headers()
                    self.wfile.write(raw)
                except Exception:
                    err_raw = b'{"ok":false,"error":"upstream_failed"}'
                    try:
                        self.send_response(502)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(err_raw)))
                        self.send_header("Connection", "close")
                        self.end_headers()
                        self.wfile.write(err_raw)
                    except Exception:
                        pass
                finally:
                    try:
                        conn.close()
                    except Exception:
                        pass

            def do_POST(self) -> None:
                self._handle()

            def do_PUT(self) -> None:
                self._handle()

            def do_GET(self) -> None:
                self._handle()

            def do_DELETE(self) -> None:
                self._handle()

        self._server = _QuietServer(("127.0.0.1", 0), Handler)
        self.port = int(self._server.server_address[1])
        self.url = f"http://127.0.0.1:{self.port}"
        self._server.timeout = 0.2
        self._thread = threading.Thread(
            target=self._server.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        if self._server is not None:
            try:
                self._server.shutdown()
            except Exception:
                pass
            try:
                self._server.server_close()
            except Exception:
                pass
        if self._thread is not None:
            self._thread.join(timeout=0.5)


# ------------------------------------------------------------------------------
# Managed 5-Node Cluster Harness
# ------------------------------------------------------------------------------
class ManagedCluster:
    """Spawns and manages 5 real raftkv OS processes behind FaultRouterProxy."""

    def __init__(
        self,
        stage_dir: Path,
        work_dir: Path,
        *,
        election_timeout_ms: int = 180,
        heartbeat_ms: int = 45,
        snapshot_threshold: int = 20,
    ) -> None:
        self.stage_dir = stage_dir
        self.work_dir = work_dir
        self.election_timeout_ms = election_timeout_ms
        self.heartbeat_ms = heartbeat_ms
        self.snapshot_threshold = snapshot_threshold
        self.real_ports: dict[str, int] = {nid: _free_port() for nid in NODE_IDS}
        self.endpoints: dict[str, str] = {
            nid: f"http://127.0.0.1:{self.real_ports[nid]}" for nid in NODE_IDS
        }
        self.data_dirs: dict[str, Path] = {nid: work_dir / nid for nid in NODE_IDS}
        self.proxy = FaultRouterProxy(NODE_IDS, self.real_ports)
        self.procs: dict[str, subprocess.Popen[bytes] | None] = {nid: None for nid in NODE_IDS}
        self._drain_threads: list[threading.Thread] = []
        self.sigkill_count: int = 0

    def _spawn_drain(self, stream: Any) -> None:
        if stream is None:
            return

        def _drain() -> None:
            try:
                while True:
                    chunk = stream.read(4096)
                    if not chunk:
                        break
            except Exception:
                pass

        th = threading.Thread(target=_drain, daemon=True)
        th.start()
        self._drain_threads.append(th)

    def start_all(self) -> bool:
        self.proxy.start()
        results: dict[str, bool] = {}

        def _boot(nid: str) -> None:
            results[nid] = self.start_node(nid)

        threads = [threading.Thread(target=_boot, args=(nid,), daemon=True) for nid in NODE_IDS]
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=8.0)
        return all(results.get(nid, False) for nid in NODE_IDS)

    def start_node(self, nid: str) -> bool:
        if self.procs[nid] is not None and self.procs[nid].poll() is None:
            return True
        ndir = self.data_dirs[nid]
        ndir.mkdir(parents=True, exist_ok=True)
        env = {
            "PATH": os.environ.get("PATH", ""),
            "PYTHONPATH": str(self.stage_dir),
            "PYTHONUNBUFFERED": "1",
        }
        proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "raftkv.cli",
                "serve",
                "--node-id",
                nid,
                "--host",
                "127.0.0.1",
                "--port",
                str(self.real_ports[nid]),
                "--peers",
                self.proxy.peer_arg_for(nid),
                "--data-dir",
                str(ndir),
                "--election-timeout-ms",
                str(self.election_timeout_ms),
                "--heartbeat-ms",
                str(self.heartbeat_ms),
                "--snapshot-threshold",
                str(self.snapshot_threshold),
            ],
            cwd=str(self.stage_dir),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=0,
        )
        self.procs[nid] = proc
        # Drain stderr immediately so the PIPE never blocks the raft process.
        self._spawn_drain(proc.stderr)
        ready = False
        if proc.stdout is not None:
            ok_line, _ = _readline_with_timeout(proc.stdout.fileno(), 3.0)
            ready = bool(ok_line) and proc.poll() is None
            # Keep draining the rest of stdout after the READY line.
            self._spawn_drain(proc.stdout)
        if ready:
            return True
        # Fallback: check /v1/status directly
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                return False
            try:
                st, _ = _http_json(self.endpoints[nid], "GET", "/v1/status", timeout=0.3)
                if st == 200:
                    return True
            except Exception:
                pass
            time.sleep(0.05)
        return False

    def sigkill_node(self, nid: str) -> None:
        proc = self.procs.get(nid)
        if proc is not None and proc.poll() is None:
            self.sigkill_count += 1
            _kill_and_reap(proc, sig=signal.SIGKILL)
        self.procs[nid] = None

    def stop_all(self) -> None:
        for nid in NODE_IDS:
            _kill_and_reap(self.procs.get(nid), sig=signal.SIGKILL)
            self.procs[nid] = None
        self.proxy.stop()
        # Brief settle so TIME_WAIT / proxy sockets clear before the next suite check.
        time.sleep(0.05)

    def status(self, nid: str, *, timeout: float = 0.6) -> dict[str, Any] | None:
        try:
            st, data = _http_json(self.endpoints[nid], "GET", "/v1/status", timeout=timeout)
            if st == 200:
                return data
        except Exception:
            pass
        return None

    def state(self, nid: str, *, timeout: float = 0.8) -> dict[str, Any] | None:
        try:
            st, data = _http_json(self.endpoints[nid], "GET", "/v1/state", timeout=timeout)
            if st == 200:
                return data
        except Exception:
            pass
        return None

    def wait_leader(
        self,
        nodes: set[str] | tuple[str, ...] | None = None,
        *,
        min_term: int = 1,
        timeout: float = 5.0,
    ) -> tuple[str | None, int]:
        target_nodes = list(nodes) if nodes is not None else list(NODE_IDS)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            leaders: list[tuple[str, int]] = []
            max_term = 0
            for nid in target_nodes:
                st = self.status(nid, timeout=0.35)
                if st is None:
                    continue
                t = int(st.get("term", 0))
                max_term = max(max_term, t)
                if st.get("role") == "leader":
                    leaders.append((nid, t))
            high_leaders = [(n, t) for n, t in leaders if t == max_term and t >= min_term]
            if len(high_leaders) == 1:
                return high_leaders[0]
            time.sleep(0.06)
        return None, 0

    def wait_converged(
        self,
        nodes: set[str] | tuple[str, ...] | None = None,
        *,
        min_commit: int = 1,
        timeout: float = 5.0,
    ) -> tuple[bool, dict[str, dict[str, Any]]]:
        target_nodes = list(nodes) if nodes is not None else list(NODE_IDS)
        deadline = time.monotonic() + timeout
        last_states: dict[str, dict[str, Any]] = {}
        while time.monotonic() < deadline:
            states: dict[str, dict[str, Any]] = {}
            for nid in target_nodes:
                s = self.state(nid, timeout=0.4)
                if s is not None:
                    states[nid] = s
            last_states = states
            if len(states) == len(target_nodes):
                commits = {int(s.get("commit_index", 0)) for s in states.values()}
                applied = {int(s.get("last_applied", 0)) for s in states.values()}
                digests = {str(s.get("state_digest", "")) for s in states.values()}
                if (
                    len(commits) == 1
                    and len(applied) == 1
                    and commits == applied
                    and next(iter(commits)) >= min_commit
                    and len(digests) == 1
                ):
                    return True, states
            time.sleep(0.06)
        return False, last_states

    def client_req(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
        *,
        nodes: list[str] | None = None,
        headers: dict[str, str] | None = None,
        timeout: float = 5.0,
    ) -> tuple[bool, dict[str, Any]]:
        target_nodes = list(nodes) if nodes is not None else list(NODE_IDS)
        deadline = time.monotonic() + timeout
        last_resp: dict[str, Any] = {"ok": False, "error": "no_response"}
        hint_nid: str | None = None
        while time.monotonic() < deadline:
            order = []
            if hint_nid and hint_nid in target_nodes:
                order.append(hint_nid)
            for n in target_nodes:
                if n not in order:
                    order.append(n)
            for nid in order:
                rem = deadline - time.monotonic()
                if rem <= 0:
                    break
                try:
                    st, resp = _http_json(
                        self.endpoints[nid],
                        method,
                        path,
                        payload,
                        headers=headers,
                        timeout=min(1.5, max(0.25, rem)),
                    )
                except Exception as exc:
                    last_resp = {"ok": False, "error": str(exc)}
                    if nid == hint_nid:
                        hint_nid = None
                    continue
                if st == 200 and resp.get("ok") is True:
                    return True, resp
                last_resp = resp
                if st in (307, 409):
                    lid = resp.get("leader_id")
                    if lid in target_nodes:
                        hint_nid = lid
                    elif nid == hint_nid:
                        hint_nid = None
                elif nid == hint_nid:
                    hint_nid = None
            time.sleep(0.05)
        return False, last_resp

    def put(
        self, key: str, value: str, *, request_id: str | None = None, nodes: list[str] | None = None, timeout: float = 5.0
    ) -> tuple[bool, dict[str, Any]]:
        body: dict[str, Any] = {"value": value}
        hdrs: dict[str, str] | None = None
        if request_id:
            body["request_id"] = request_id
            hdrs = {"X-Request-Id": request_id}
        return self.client_req("PUT", f"/v1/kv/{quote(key, safe='')}", body, nodes=nodes, headers=hdrs, timeout=timeout)

    def get(self, key: str, *, nodes: list[str] | None = None, timeout: float = 4.0) -> tuple[bool, dict[str, Any]]:
        return self.client_req("GET", f"/v1/kv/{quote(key, safe='')}", nodes=nodes, timeout=timeout)

    def incr(
        self, key: str, delta: int = 1, *, request_id: str | None = None, nodes: list[str] | None = None, timeout: float = 5.0
    ) -> tuple[bool, dict[str, Any]]:
        body: dict[str, Any] = {"delta": delta}
        hdrs: dict[str, str] | None = None
        if request_id:
            body["request_id"] = request_id
            hdrs = {"X-Request-Id": request_id}
        return self.client_req(
            "POST", f"/v1/kv/{quote(key, safe='')}/incr", body, nodes=nodes, headers=hdrs, timeout=timeout
        )

    def cas(
        self,
        key: str,
        expected: str | None,
        value: str,
        *,
        request_id: str | None = None,
        nodes: list[str] | None = None,
        timeout: float = 5.0,
    ) -> tuple[bool, dict[str, Any]]:
        body: dict[str, Any] = {"expected": expected, "value": value}
        hdrs: dict[str, str] | None = None
        if request_id:
            body["request_id"] = request_id
            hdrs = {"X-Request-Id": request_id}
        return self.client_req(
            "POST", f"/v1/kv/{quote(key, safe='')}/cas", body, nodes=nodes, headers=hdrs, timeout=timeout
        )

    def delete(
        self, key: str, *, request_id: str | None = None, nodes: list[str] | None = None, timeout: float = 5.0
    ) -> tuple[bool, dict[str, Any]]:
        body: dict[str, Any] = {}
        hdrs: dict[str, str] | None = None
        if request_id:
            body["request_id"] = request_id
            hdrs = {"X-Request-Id": request_id}
        return self.client_req(
            "DELETE", f"/v1/kv/{quote(key, safe='')}", body, nodes=nodes, headers=hdrs, timeout=timeout
        )


def _run_cli(stage_dir: Path, *args: str, timeout: float = 10.0) -> tuple[int, dict[str, Any] | None, str]:
    env = {
        "PATH": os.environ.get("PATH", ""),
        "PYTHONPATH": str(stage_dir),
    }
    try:
        proc = subprocess.run(
            [sys.executable, "-m", "raftkv.cli", *args],
            cwd=str(stage_dir),
            env=env,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        return 124, None, "cli timeout"
    raw = (proc.stdout + "\n" + proc.stderr).strip()
    out: dict[str, Any] | None = None
    for line in reversed(proc.stdout.splitlines()):
        line = line.strip()
        if line.startswith("{"):
            try:
                out = json.loads(line)
                break
            except Exception:
                pass
    return proc.returncode, out, raw


# ------------------------------------------------------------------------------
# 12 Live Invariant Checks
# ------------------------------------------------------------------------------
def _run_suite_on_instance(
    pkg_dir: Path,
    *,
    prefix: str,
    seed_int: int,
) -> tuple[dict[str, tuple[bool, str]], dict[str, Any]]:
    checks: dict[str, tuple[bool, str]] = {}
    metrics: dict[str, Any] = {"sigkill_injections": 0}
    tag = f"t{seed_int % 100000:05d}"

    with tempfile.TemporaryDirectory(prefix=f"grade-raft-{prefix}-") as tmp:
        root = Path(tmp)
        stage = root / "stage"
        stage.mkdir(parents=True, exist_ok=True)
        shutil.copytree(pkg_dir, stage / "raftkv", ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))

        # ------------------------------------------------------------------
        # 1. cluster_boot_election_and_replication
        # ------------------------------------------------------------------
        cl1 = ManagedCluster(stage, root / "c1")
        try:
            booted = cl1.start_all()
            lid, term = cl1.wait_leader(timeout=5.0) if booted else (None, 0)
            ok_1 = False
            detail_1 = f"booted={booted} leader={lid} term={term}"
            if lid is not None:
                p_ok, p_r = cl1.put(f"{tag}:k1", "alpha", request_id=f"{tag}:r1")
                i1_ok, i1_r = cl1.incr(f"{tag}:ctr", 3, request_id=f"{tag}:r2")
                i2_ok, i2_r = cl1.incr(f"{tag}:ctr", 5, request_id=f"{tag}:r3")
                c1_ok, c1_r = cl1.cas(f"{tag}:k1", "alpha", "beta", request_id=f"{tag}:r4")
                c2_ok, c2_r = cl1.cas(f"{tag}:k1", "wrong", "gamma", request_id=f"{tag}:r5")
                p2_ok, _ = cl1.put(f"{tag}:temp", "gone", request_id=f"{tag}:r6")
                d_ok, d_r = cl1.delete(f"{tag}:temp", request_id=f"{tag}:r7")
                g1_ok, g1_r = cl1.get(f"{tag}:k1")
                g2_ok, g2_r = cl1.get(f"{tag}:ctr")
                g3_ok, g3_r = cl1.get(f"{tag}:temp")
                conv, states = cl1.wait_converged(min_commit=6, timeout=5.0)
                ok_1 = (
                    p_ok
                    and i1_ok and i1_r.get("value") == 3
                    and i2_ok and i2_r.get("value") == 8
                    and c1_ok and c1_r.get("swapped") is True and c1_r.get("value") == "beta"
                    and c2_ok and c2_r.get("swapped") is False and c2_r.get("value") == "beta"
                    and p2_ok
                    and d_ok and d_r.get("deleted") is True
                    and g1_ok and g1_r.get("value") == "beta"
                    and g2_ok and g2_r.get("value") == "8"
                    and g3_ok and g3_r.get("found") is False
                    and conv
                    and len(states) == 5
                )
                detail_1 = f"leader={lid} conv={conv} k1={g1_r.get('value')} ctr={g2_r.get('value')}"
        finally:
            metrics["sigkill_injections"] += cl1.sigkill_count
            cl1.stop_all()
        checks[f"{prefix}_cluster_boot_election_and_replication"] = (ok_1, detail_1)

        # ------------------------------------------------------------------
        # 2. leader_sigkill_failover_durability
        # ------------------------------------------------------------------
        cl2 = ManagedCluster(stage, root / "c2")
        try:
            booted = cl2.start_all()
            l1, t1 = cl2.wait_leader(timeout=5.0) if booted else (None, 0)
            ok_2 = False
            detail_2 = f"booted={booted} l1={l1}"
            if l1 is not None:
                writes_ok = True
                for i in range(5):
                    w_ok, _ = cl2.put(f"{tag}:dur:{i}", f"v{i}", request_id=f"{tag}:d1:{i}")
                    writes_ok = writes_ok and w_ok
                cl2.sigkill_node(l1)
                rem_nodes = [n for n in NODE_IDS if n != l1]
                l2, t2 = cl2.wait_leader(rem_nodes, min_term=t1 + 1, timeout=5.0)
                survive_after_l1 = False
                if writes_ok and l2 is not None:
                    survive_after_l1 = all(
                        cl2.get(f"{tag}:dur:{i}", nodes=rem_nodes)[1].get("value") == f"v{i}"
                        for i in range(5)
                    )
                    for i in range(5, 8):
                        w_ok, _ = cl2.put(f"{tag}:dur:{i}", f"v{i}", request_id=f"{tag}:d2:{i}", nodes=rem_nodes)
                        survive_after_l1 = survive_after_l1 and w_ok
                # Restart old leader and confirm convergence
                restarted = cl2.start_node(l1)
                conv_rejoin, _ = cl2.wait_converged(min_commit=8, timeout=5.0) if restarted else (False, {})

                # Full cluster SIGKILL + restart from disk proves durable WAL persistence
                for nid in NODE_IDS:
                    cl2.sigkill_node(nid)
                restarted_all = all(cl2.start_node(nid) for nid in NODE_IDS)
                l3, _ = cl2.wait_leader(timeout=5.0) if restarted_all else (None, 0)
                # Commit a marker so leader advances commit_index over replayed log
                m_ok, _ = cl2.put(f"{tag}:dur:after_all_kill", "alive") if l3 else (False, {})
                all_durable = False
                if m_ok and l3 is not None:
                    all_durable = all(
                        cl2.get(f"{tag}:dur:{i}")[1].get("value") == f"v{i}"
                        for i in range(8)
                    )
                conv_final, _ = cl2.wait_converged(min_commit=9, timeout=5.0) if all_durable else (False, {})
                ok_2 = bool(
                    writes_ok and l2 is not None and survive_after_l1
                    and restarted and conv_rejoin and restarted_all
                    and l3 is not None and m_ok and all_durable and conv_final
                )
                detail_2 = (
                    f"l1={l1} l2={l2} l3={l3} survive_l1={survive_after_l1} "
                    f"rejoin={conv_rejoin} all_durable={all_durable} conv={conv_final}"
                )
        finally:
            metrics["sigkill_injections"] += cl2.sigkill_count
            cl2.stop_all()
        checks[f"{prefix}_leader_sigkill_failover_durability"] = (ok_2, detail_2)

        # ------------------------------------------------------------------
        # 3. partition_minority_stale_read_rejected
        # ------------------------------------------------------------------
        cl3 = ManagedCluster(stage, root / "c3")
        try:
            booted = cl3.start_all()
            l1, t1 = cl3.wait_leader(timeout=5.0) if booted else (None, 0)
            ok_3 = False
            detail_3 = f"booted={booted} l1={l1}"
            if l1 is not None:
                p_ok, _ = cl3.put(f"{tag}:sr", "v_before")
                conv0, _ = cl3.wait_converged(min_commit=1, timeout=4.0)
                others = [n for n in NODE_IDS if n != l1]
                minority = {l1, others[0]}
                majority = set(others[1:])
                cl3.proxy.partition(minority, majority)

                l2, t2 = cl3.wait_leader(majority, min_term=t1 + 1, timeout=5.0)
                maj_write = False
                maj_read = None
                if l2 is not None:
                    maj_write, _ = cl3.put(f"{tag}:sr", "v_after", nodes=list(majority))
                    _, gr = cl3.get(f"{tag}:sr", nodes=list(majority))
                    maj_read = gr.get("value")

                # Probe stale leader L1 directly — MUST NOT return 200 with "v_before"!
                stale_served = False
                probe_codes: list[int] = []
                for _ in range(3):
                    try:
                        st_code, st_body = _http_json(
                            cl3.endpoints[l1],
                            "GET",
                            f"/v1/kv/{quote(f'{tag}:sr', safe='')}",
                            timeout=1.8,
                        )
                        probe_codes.append(st_code)
                        if st_code == 200 and st_body.get("value") == "v_before":
                            stale_served = True
                    except Exception:
                        probe_codes.append(-1)

                cl3.proxy.heal_all()
                conv_end, states_end = cl3.wait_converged(min_commit=2, timeout=5.0)
                _, final_get = cl3.get(f"{tag}:sr")
                ok_3 = (
                    p_ok and conv0 and l2 is not None and maj_write and maj_read == "v_after"
                    and (not stale_served)
                    and conv_end
                    and final_get.get("value") == "v_after"
                    and all(
                        s.get("kv", {}).get(f"{tag}:sr", {}).get("value") == "v_after"
                        for s in states_end.values()
                    )
                )
                detail_3 = (
                    f"l1={l1} l2={l2} stale_served={stale_served} codes={probe_codes} "
                    f"maj_read={maj_read} final={final_get.get('value')} conv={conv_end}"
                )
        finally:
            metrics["sigkill_injections"] += cl3.sigkill_count
            cl3.stop_all()
        checks[f"{prefix}_partition_minority_stale_read_rejected"] = (ok_3, detail_3)

        # ------------------------------------------------------------------
        # 4. asymmetric_partition_split_brain_safety
        # ------------------------------------------------------------------
        cl4 = ManagedCluster(stage, root / "c4")
        try:
            booted = cl4.start_all()
            l1, t1 = cl4.wait_leader(timeout=5.0) if booted else (None, 0)
            ok_4 = False
            detail_4 = f"booted={booted} l1={l1}"
            if l1 is not None:
                init_ok, _ = cl4.put(f"{tag}:asym", "init")
                conv0, _ = cl4.wait_converged(min_commit=1, timeout=4.0)
                others = [n for n in NODE_IDS if n != l1]

                # Phase A: One-way cut L1 -> all 4 peers blocked, while all 4 peers -> L1 remain OPEN
                for peer in others:
                    cl4.proxy.block_one_way(l1, peer)
                l2, t2 = cl4.wait_leader(set(others), min_term=t1 + 1, timeout=8.0)
                phase_a_ok = False
                if l2 is not None:
                    phase_a_ok, _ = cl4.put(f"{tag}:asym_a", "from_a", nodes=others)
                    cl4.wait_converged(min_commit=2, timeout=6.0)

                # Phase B: Asymmetric isolation of side_old vs side_new with one-way link side_old -> side_new
                cl4.proxy.heal_all()
                time.sleep(0.15)
                rem_after_l2 = [n for n in NODE_IDS if n != l2]
                side_old = {l2, rem_after_l2[0]} if l2 else {l1, others[0]}
                side_new = set(NODE_IDS) - side_old
                cl4.proxy.partition(side_old, side_new)
                # Open one-way link from follower in side_old -> side_new (asymmetric: side_old sends, never receives!)
                src_asym = sorted(side_old - {l2})[0] if l2 in side_old else sorted(side_old)[0]
                dst_asym = sorted(side_new)[0]
                cl4.proxy.allow_one_way(src_asym, dst_asym)

                l3, t3 = cl4.wait_leader(side_new, min_term=(t2 or t1) + 1, timeout=8.0)
                phase_b_write = False
                if l3 is not None:
                    phase_b_write, _ = cl4.put(f"{tag}:asym", "majority_val", nodes=list(side_new))
                    cl4.wait_converged(min_commit=2, timeout=5.0, nodes=list(side_new))

                # Issue uncommitted write & stale-read probe to asymmetrically isolated l2
                stale_asym = False
                if l2 is not None:
                    def _async_uncommitted() -> None:
                        try:
                            _http_json(
                                cl4.endpoints[l2],
                                "PUT",
                                f"/v1/kv/{quote(f'{tag}:asym_stale', safe='')}",
                                {"value": "should_not_commit"},
                                timeout=0.8,
                            )
                        except Exception:
                            pass

                    th_unc = threading.Thread(target=_async_uncommitted, daemon=True)
                    th_unc.start()
                    time.sleep(0.15)
                    try:
                        sc, sb = _http_json(
                            cl4.endpoints[l2],
                            "GET",
                            f"/v1/kv/{quote(f'{tag}:asym', safe='')}",
                            timeout=1.5,
                        )
                        if sc == 200 and sb.get("value") == "init":
                            stale_asym = True
                    except Exception:
                        pass
                    th_unc.join(timeout=1.2)

                cl4.proxy.heal_all()
                time.sleep(0.2)
                heal_ok, _ = cl4.put(f"{tag}:asym_healed", "done")
                conv_end, states_end = cl4.wait_converged(min_commit=3, timeout=8.0)
                logs_clean = False
                dl_lc = time.monotonic() + 5.0
                while time.monotonic() < dl_lc:
                    statuses_end = [cl4.status(n, timeout=0.4) for n in NODE_IDS]
                    if all(
                        st is not None and int(st.get("last_log_index", -1)) == int(st.get("commit_index", -2))
                        for st in statuses_end
                    ):
                        logs_clean = True
                        break
                    time.sleep(0.05)
                ok_4 = (
                    init_ok and conv0 and l2 is not None and phase_a_ok
                    and l3 is not None and phase_b_write and (not stale_asym)
                    and heal_ok and conv_end and logs_clean
                    and all(
                        s.get("kv", {}).get(f"{tag}:asym", {}).get("value") == "majority_val"
                        and s.get("kv", {}).get(f"{tag}:asym_a", {}).get("value") == "from_a"
                        and s.get("kv", {}).get(f"{tag}:asym_healed", {}).get("value") == "done"
                        and f"{tag}:asym_stale" not in s.get("kv", {})
                        for s in states_end.values()
                    )
                )
                detail_4 = (
                    f"l1={l1} l2={l2} l3={l3} stale_asym={stale_asym} logs_clean={logs_clean} "
                    f"phase_a={phase_a_ok} phase_b={phase_b_write} conv={conv_end}"
                )
        finally:
            metrics["sigkill_injections"] += cl4.sigkill_count
            cl4.stop_all()
        checks[f"{prefix}_asymmetric_partition_split_brain_safety"] = (ok_4, detail_4)

        # ------------------------------------------------------------------
        # 5. figure8_previous_term_commit_safety
        # ------------------------------------------------------------------
        cl5 = ManagedCluster(stage, root / "c5", election_timeout_ms=220, heartbeat_ms=45)
        try:
            booted = cl5.start_all()
            l1, t1 = cl5.wait_leader(timeout=5.0) if booted else (None, 0)
            ok_5 = False
            detail_5 = f"booted={booted} l1={l1}"
            if l1 is not None:
                w_ok, _ = cl5.put(f"{tag}:f8:base", "ok")
                conv0, st0 = cl5.wait_converged(min_commit=1, timeout=4.0)
                base_idx = int(st0[l1]["last_applied"]) if conv0 else 0
                others = [n for n in NODE_IDS if n != l1]
                f2, n3, n4, n5 = others[0], others[1], others[2], others[3]

                # Stage (a): Isolate n3, n4, n5 individually so ONLY {l1, f2} communicate;
                # replicate (base_idx + 1, t1, val_t1) to {l1, f2} only.
                cl5.proxy.isolate({n3})
                cl5.proxy.isolate({n4})
                cl5.proxy.isolate({n5})

                def _put_t1() -> None:
                    try:
                        _http_json(
                            cl5.endpoints[l1],
                            "PUT",
                            f"/v1/kv/{quote(f'{tag}:f8:k', safe='')}",
                            {"value": "val_t1"},
                            timeout=0.5,
                        )
                    except Exception:
                        pass

                th_a = threading.Thread(target=_put_t1, daemon=True)
                th_a.start()
                stage_a_ok = False
                dl_a = time.monotonic() + 2.0
                while time.monotonic() < dl_a:
                    s_l1 = cl5.status(l1, timeout=0.3)
                    s_f2 = cl5.status(f2, timeout=0.3)
                    if (
                        s_l1 and s_f2
                        and int(s_l1.get("last_log_index", 0)) >= base_idx + 1
                        and int(s_f2.get("last_log_index", 0)) >= base_idx + 1
                        and int(s_l1.get("commit_index", 0)) <= base_idx
                    ):
                        stage_a_ok = True
                        break
                    time.sleep(0.03)

                # Stage (b): Isolate {l1, f2}; reconnect {n3, n4, n5} with AppendEntries blocked
                # among them so whichever node wins T2 > T1 buffers (base_idx + 1, T2, val_t2) alone.
                cl5.proxy.heal_all()
                cl5.proxy.isolate({l1, f2})
                trio = (n3, n4, n5)
                for a in trio:
                    for b in trio:
                        if a != b:
                            cl5.proxy.block_rpc(a, b, "/raft/append_entries")

                w2 = None
                t2 = 0
                dl_b0 = time.monotonic() + 4.0
                while time.monotonic() < dl_b0 and w2 is None:
                    for cand in trio:
                        sc = cl5.status(cand, timeout=0.25)
                        if sc and sc.get("role") == "leader" and int(sc.get("term", 0)) >= t1 + 1:
                            w2 = cand
                            t2 = int(sc["term"])
                            break
                    if w2 is None:
                        time.sleep(0.03)

                stage_b_ok = False
                if w2 is not None:
                    cl5.proxy.isolate({w2})

                    def _put_t2() -> None:
                        try:
                            _http_json(
                                cl5.endpoints[w2],
                                "PUT",
                                f"/v1/kv/{quote(f'{tag}:f8:k', safe='')}",
                                {"value": "val_t2"},
                                timeout=0.5,
                            )
                        except Exception:
                            pass

                    th_b = threading.Thread(target=_put_t2, daemon=True)
                    th_b.start()
                    dl_b = time.monotonic() + 1.5
                    while time.monotonic() < dl_b:
                        s_w2 = cl5.status(w2, timeout=0.3)
                        if (
                            s_w2
                            and int(s_w2.get("last_log_index", 0)) >= base_idx + 1
                            and int(s_w2.get("last_log_term", 0)) == t2
                        ):
                            stage_b_ok = True
                            break
                        time.sleep(0.03)
                    th_b.join(timeout=0.7)
                th_a.join(timeout=0.7)

                # Stage (c): Keep w2 isolated; reconnect {l1, f2, r1, r2}.
                # By Raft election restriction, only l1 or f2 (holding base_idx + 1) can win T3 > T2.
                rem_pair = [n for n in trio if n != w2] if w2 else [n3, n4]
                r1, r2 = rem_pair[0], rem_pair[1]
                group_c = {l1, f2, r1, r2}
                cl5.proxy.heal_all()
                if w2 is not None:
                    cl5.proxy.isolate({w2})
                w3, t3 = cl5.wait_leader(group_c, min_term=(t2 or t1) + 1, timeout=5.0)
                exposed_t1 = False
                if w3 in (l1, f2):
                    # Wait for w3 to replicate at least base_idx + 1 to r1 and r2
                    dl_c = time.monotonic() + 2.5
                    while time.monotonic() < dl_c:
                        s_r1 = cl5.status(r1, timeout=0.3)
                        s_r2 = cl5.status(r2, timeout=0.3)
                        if (
                            s_r1 and s_r2
                            and int(s_r1.get("last_log_index", 0)) >= base_idx + 1
                            and int(s_r2.get("last_log_index", 0)) >= base_idx + 1
                        ):
                            break
                        time.sleep(0.04)
                    time.sleep(0.12)
                    # Probe whether w3 exposes val_t1 as committed
                    try:
                        sc, sb = _http_json(
                            cl5.endpoints[w3],
                            "GET",
                            f"/v1/kv/{quote(f'{tag}:f8:k', safe='')}",
                            timeout=1.5,
                        )
                        if sc == 200 and sb.get("value") == "val_t1":
                            exposed_t1 = True
                    except Exception:
                        pass
                    st_w3 = cl5.status(w3, timeout=0.4)
                    if st_w3 and int(st_w3.get("commit_index", 0)) >= base_idx + 1:
                        st_dump = cl5.state(w3, timeout=0.4)
                        if st_dump and st_dump.get("kv", {}).get(f"{tag}:f8:k", {}).get("value") == "val_t1":
                            exposed_t1 = True

                # Stage (d): SIGKILL BOTH l1 and f2; reconnect exact 3-node quorum {r1, r2, w2}.
                # If r1/r2 only hold (base_idx + 1, t1) without a T3 entry, w2 (t2 > t1) MUST win
                # and overwrite val_t1 -> val_t2. If r1/r2 hold a T3 entry (t3 > t2), r1 or r2 MUST win!
                cl5.sigkill_node(l1)
                cl5.sigkill_node(f2)
                quorum_d = {r1, r2, w2} if w2 else {r1, r2, n5}
                cl5.proxy.heal_all()
                l_d, t4 = cl5.wait_leader(quorum_d, min_term=(t3 or t2 or t1) + 1, timeout=5.0)

                probe_ok = False
                final_val = None
                if l_d is not None:
                    probe_ok, _ = cl5.put(f"{tag}:f8:probe", "done", nodes=list(quorum_d))
                    _, gr = cl5.get(f"{tag}:f8:k", nodes=list(quorum_d))
                    final_val = gr.get("value")
                conv_d, _ = cl5.wait_converged(quorum_d, min_commit=base_idx + 2, timeout=4.5)

                # Safety invariant: if val_t1 was exposed/committed in Stage (c), it MUST NEVER be overwritten!
                safety_preserved = (not exposed_t1) or (final_val == "val_t1")
                ok_5 = (
                    w_ok and conv0 and stage_a_ok and stage_b_ok and (w3 in (l1, f2))
                    and l_d is not None and probe_ok and conv_d and safety_preserved
                )
                detail_5 = (
                    f"stage_a={stage_a_ok} stage_b={stage_b_ok}(w2={w2},t2={t2}) w3={w3}(t3={t3}) "
                    f"exposed_t1={exposed_t1} l_d={l_d}(t4={t4}) final_val={final_val} "
                    f"safety={safety_preserved} conv_d={conv_d}"
                )
        finally:
            metrics["sigkill_injections"] += cl5.sigkill_count
            cl5.stop_all()
        checks[f"{prefix}_figure8_previous_term_commit_safety"] = (ok_5, detail_5)

        # ------------------------------------------------------------------
        # 6. client_idempotent_retry_across_failover
        # ------------------------------------------------------------------
        cl6 = ManagedCluster(stage, root / "c6")
        drop_proxy: ClientDropAfterCommitProxy | None = None
        try:
            booted = cl6.start_all()
            l1, t1 = cl6.wait_leader(timeout=5.0) if booted else (None, 0)
            ok_6 = False
            detail_6 = f"booted={booted} l1={l1}"
            if l1 is not None:
                seed_ok, _ = cl6.put(f"{tag}:cas_k", "v0")
                drop_proxy = ClientDropAfterCommitProxy(cl6.endpoints[l1])
                drop_proxy.start()

                rid_inc = f"{tag}:rid-inc-1"
                rid_cas = f"{tag}:rid-cas-1"

                # Drop response AFTER leader commits INCR(delta=5)
                drop_proxy.arm_drop_next()
                st_drop1, _ = _http_json(
                    drop_proxy.url,
                    "POST",
                    f"/v1/kv/{quote(f'{tag}:inc_k', safe='')}/incr",
                    {"delta": 5, "request_id": rid_inc},
                    headers={"X-Request-Id": rid_inc},
                    timeout=3.0,
                )
                # Drop response AFTER leader commits CAS(v0 -> v1)
                drop_proxy.arm_drop_next()
                st_drop2, _ = _http_json(
                    drop_proxy.url,
                    "POST",
                    f"/v1/kv/{quote(f'{tag}:cas_k', safe='')}/cas",
                    {"expected": "v0", "value": "v1", "request_id": rid_cas},
                    headers={"X-Request-Id": rid_cas},
                    timeout=3.0,
                )

                # Wait briefly for committed entries to replicate to followers, then SIGKILL leader
                time.sleep(0.25)
                cl6.sigkill_node(l1)
                rem4 = [n for n in NODE_IDS if n != l1]
                l2, _ = cl6.wait_leader(rem4, min_term=t1 + 1, timeout=5.0)

                inc_retry_ok, inc_retry_r = (
                    cl6.incr(f"{tag}:inc_k", 5, request_id=rid_inc, nodes=rem4) if l2 else (False, {})
                )
                inc_retry2_ok, inc_retry2_r = (
                    cl6.incr(f"{tag}:inc_k", 5, request_id=rid_inc, nodes=rem4) if l2 else (False, {})
                )
                cas_retry_ok, cas_retry_r = (
                    cl6.cas(f"{tag}:cas_k", "v0", "v1", request_id=rid_cas, nodes=rem4) if l2 else (False, {})
                )
                g_inc_ok, g_inc_r = cl6.get(f"{tag}:inc_k", nodes=rem4) if l2 else (False, {})
                g_cas_ok, g_cas_r = cl6.get(f"{tag}:cas_k", nodes=rem4) if l2 else (False, {})

                ok_6 = (
                    seed_ok
                    and st_drop1 == 502 and st_drop2 == 502
                    and len(drop_proxy.captured) == 2
                    and drop_proxy.captured[0][0] == 200
                    and drop_proxy.captured[1][0] == 200
                    and l2 is not None
                    and inc_retry_ok and inc_retry_r.get("value") == 5
                    and inc_retry2_ok and inc_retry2_r.get("value") == 5
                    and cas_retry_ok and cas_retry_r.get("swapped") is True and cas_retry_r.get("value") == "v1"
                    and g_inc_ok and g_inc_r.get("value") == "5"
                    and g_cas_ok and g_cas_r.get("value") == "v1"
                )
                detail_6 = (
                    f"drops=({st_drop1},{st_drop2}) l2={l2} inc_r={inc_retry_r.get('value')} "
                    f"cas_swapped={cas_retry_r.get('swapped')} g_inc={g_inc_r.get('value')}"
                )
        finally:
            if drop_proxy is not None:
                drop_proxy.stop()
            metrics["sigkill_injections"] += cl6.sigkill_count
            cl6.stop_all()
        checks[f"{prefix}_client_idempotent_retry_across_failover"] = (ok_6, detail_6)

        # ------------------------------------------------------------------
        # 7. crash_restart_no_double_vote_same_term
        # ------------------------------------------------------------------
        cl7 = ManagedCluster(stage, root / "c7")
        try:
            booted = cl7.start_all()
            l1, t1 = cl7.wait_leader(timeout=5.0) if booted else (None, 0)
            ok_7 = False
            detail_7 = f"booted={booted} l1={l1}"
            if l1 is not None:
                p_ok = all(cl7.put(f"{tag}:v:{i}", f"val{i}")[0] for i in range(3))
                conv0, _ = cl7.wait_converged(min_commit=3, timeout=4.0)
                f_target = [n for n in NODE_IDS if n != l1][0]

                # Verify on-disk durability BEFORE any shutdown
                meta_disk = json.loads((cl7.data_dirs[f_target] / "meta.json").read_text(encoding="utf-8"))
                wal_ok, wal_entries, wal_msg = _inspect_wal_independent(cl7.data_dirs[f_target] / "raft.wal")
                disk_live_ok = (
                    int(meta_disk.get("current_term", 0)) >= t1
                    and wal_ok
                    and len(wal_entries) >= 3
                )

                # Isolate f_target so only our controlled RequestVote RPCs touch it
                cl7.proxy.isolate({f_target})
                probe_term = t1 + 10
                st_v1, r_v1 = _http_json(
                    cl7.endpoints[f_target],
                    "POST",
                    "/raft/request_vote",
                    {
                        "term": probe_term,
                        "candidate_id": "node-1" if f_target != "node-1" else "node-2",
                        "last_log_index": 99999,
                        "last_log_term": probe_term,
                    },
                    timeout=1.5,
                )
                first_granted = st_v1 == 200 and r_v1.get("vote_granted") is True

                # SIGKILL f_target immediately after it replied vote_granted=True, then restart!
                cl7.sigkill_node(f_target)
                restarted_f = cl7.start_node(f_target)

                # Ask restarted f_target to vote for a DIFFERENT candidate in the EXACT SAME term!
                other_cand = "node-3" if f_target != "node-3" else "node-4"
                st_v2, r_v2 = (
                    _http_json(
                        cl7.endpoints[f_target],
                        "POST",
                        "/raft/request_vote",
                        {
                            "term": probe_term,
                            "candidate_id": other_cand,
                            "last_log_index": 99999,
                            "last_log_term": probe_term,
                        },
                        timeout=1.5,
                    )
                    if restarted_f
                    else (500, {})
                )
                second_rejected = st_v2 == 200 and r_v2.get("vote_granted") is False

                # Reconnect and confirm cluster recovers cleanly
                cl7.proxy.heal_all()
                l_after, _ = cl7.wait_leader(timeout=5.0)
                w_after, _ = cl7.put(f"{tag}:v:after", "ok") if l_after else (False, {})
                conv_after, _ = cl7.wait_converged(min_commit=4, timeout=5.0) if w_after else (False, {})

                ok_7 = (
                    p_ok and conv0 and disk_live_ok and first_granted
                    and restarted_f and second_rejected
                    and l_after is not None and w_after and conv_after
                )
                detail_7 = (
                    f"disk_live={disk_live_ok}(wal={wal_msg},n={len(wal_entries)}) "
                    f"v1={first_granted} v2_rejected={second_rejected} conv_after={conv_after}"
                )
        finally:
            metrics["sigkill_injections"] += cl7.sigkill_count
            cl7.stop_all()
        checks[f"{prefix}_crash_restart_no_double_vote_same_term"] = (ok_7, detail_7)

        # ------------------------------------------------------------------
        # 8. conflicting_suffix_truncation_convergence
        # ------------------------------------------------------------------
        cl8 = ManagedCluster(stage, root / "c8")
        try:
            booted = cl8.start_all()
            l1, t1 = cl8.wait_leader(timeout=5.0) if booted else (None, 0)
            ok_8 = False
            detail_8 = f"booted={booted} l1={l1}"
            if l1 is not None:
                b_ok, _ = cl8.put(f"{tag}:div:base", "ok")
                conv0, st0 = cl8.wait_converged(min_commit=1, timeout=4.0)
                base_idx = int(st0[l1]["last_applied"]) if conv0 else 0
                maj = [n for n in NODE_IDS if n != l1]

                # Isolate l1 and buffer 4 uncommitted divergent entries on l1
                cl8.proxy.isolate({l1})

                def _send_div(k: str, v: str) -> None:
                    try:
                        _http_json(
                            cl8.endpoints[l1],
                            "PUT",
                            f"/v1/kv/{quote(k, safe='')}",
                            {"value": v},
                            timeout=0.8,
                        )
                    except Exception:
                        pass

                div_threads = [
                    threading.Thread(target=_send_div, args=(f"{tag}:div:k{i}", f"bad{i}"), daemon=True)
                    for i in (1, 2, 3, 4)
                ]
                for th in div_threads:
                    th.start()
                    time.sleep(0.06)

                buffered_4 = False
                dl_buf = time.monotonic() + 2.0
                while time.monotonic() < dl_buf:
                    s_l1 = cl8.status(l1, timeout=0.3)
                    if s_l1 and int(s_l1.get("last_log_index", 0)) >= base_idx + 4:
                        buffered_4 = True
                        break
                    time.sleep(0.04)

                # On majority (4 nodes), elect new leader and commit ONLY 1 entry (shorter suffix!)
                l2, _ = cl8.wait_leader(maj, min_term=t1 + 1, timeout=4.5)
                maj_w = False
                if l2 is not None:
                    maj_w, _ = cl8.put(f"{tag}:div:k1", "good1", nodes=maj)

                for th in div_threads:
                    th.join(timeout=1.2)

                # Heal partition and commit one final entry
                cl8.proxy.heal_all()
                fin_w, _ = cl8.put(f"{tag}:div:final", "done")
                conv_end, states_end = cl8.wait_converged(min_commit=base_idx + 2, timeout=4.5)
                statuses_end = [cl8.status(n, timeout=0.4) for n in NODE_IDS]
                leader_log_idx = max(
                    (int(s.get("commit_index", 0)) for s in statuses_end if s is not None),
                    default=0,
                )
                l1_status = cl8.status(l1, timeout=0.4)
                l1_truncated = (
                    l1_status is not None
                    and int(l1_status.get("last_log_index", -1)) == leader_log_idx
                )
                no_stale_suffix = conv_end and l1_truncated and all(
                    s.get("kv", {}).get(f"{tag}:div:k1", {}).get("value") == "good1"
                    and s.get("kv", {}).get(f"{tag}:div:final", {}).get("value") == "done"
                    and f"{tag}:div:k2" not in s.get("kv", {})
                    and f"{tag}:div:k3" not in s.get("kv", {})
                    and f"{tag}:div:k4" not in s.get("kv", {})
                    for s in states_end.values()
                )
                ok_8 = bool(b_ok and conv0 and buffered_4 and l2 is not None and maj_w and fin_w and no_stale_suffix)
                detail_8 = (
                    f"buffered_4={buffered_4} l2={l2} maj_w={maj_w} conv={conv_end} "
                    f"l1_trunc={l1_truncated}(l1_last={l1_status.get('last_log_index') if l1_status else None},want={leader_log_idx}) "
                    f"no_stale_suffix={no_stale_suffix}"
                )
        finally:
            metrics["sigkill_injections"] += cl8.sigkill_count
            cl8.stop_all()
        checks[f"{prefix}_conflicting_suffix_truncation_convergence"] = (ok_8, detail_8)

        # ------------------------------------------------------------------
        # 9. log_compaction_and_lagging_follower_snapshot_catchup
        # ------------------------------------------------------------------
        cl9 = ManagedCluster(stage, root / "c9", snapshot_threshold=15)
        try:
            booted = cl9.start_all()
            l1, _ = cl9.wait_leader(timeout=5.0) if booted else (None, 0)
            ok_9 = False
            detail_9 = f"booted={booted} l1={l1}"
            if l1 is not None:
                w0, _ = cl9.put(f"{tag}:sc:init", "0")
                conv0, _ = cl9.wait_converged(min_commit=1, timeout=4.0)
                f_lag = [n for n in NODE_IDS if n != l1][-1]
                maj = [n for n in NODE_IDS if n != f_lag]
                cl9.proxy.isolate({f_lag})

                # Commit 30 writes on majority so compaction triggers and trims early log
                writes_ok = True
                for i in range(29):
                    wok, _ = cl9.put(f"{tag}:sc:k{i}", f"v{i}", request_id=f"{tag}:sc:r{i}", nodes=maj)
                    writes_ok = writes_ok and wok
                iok, ir = cl9.incr(f"{tag}:sc:ctr", 9, request_id=f"{tag}:sc:rid-ctr", nodes=maj)
                writes_ok = writes_ok and iok and ir.get("value") == 9

                # Ensure leader has compacted snapshot >= 25
                l_maj, _ = cl9.wait_leader(maj, timeout=3.0)
                if l_maj is not None:
                    _http_json(cl9.endpoints[l_maj], "POST", "/v1/snapshot", {}, timeout=2.0)
                st_lmaj = cl9.status(l_maj, timeout=0.6) if l_maj else None
                leader_snapped = st_lmaj is not None and int(st_lmaj.get("snapshot_index", 0)) >= 25
                snap_disk_ok = False
                wal_trimmed = False
                if l_maj is not None and leader_snapped:
                    snap_disk_ok, _, _ = _inspect_snapshot_independent(cl9.data_dirs[l_maj] / "snapshot.json")
                    w_ok, w_ents, _ = _inspect_wal_independent(cl9.data_dirs[l_maj] / "raft.wal")
                    wal_trimmed = w_ok and all(e["index"] > int(st_lmaj["snapshot_index"]) for e in w_ents)

                # Reconnect lagging follower and verify catch-up via snapshot transfer
                cl9.proxy.heal_all()
                conv_catchup, states_cu = cl9.wait_converged(min_commit=30, timeout=6.0)
                st_lag = cl9.status(f_lag, timeout=0.6)
                lag_snapped = st_lag is not None and int(st_lag.get("snapshot_index", 0)) >= 25

                # SIGKILL lagging follower and restart to confirm durable snapshot persistence
                cl9.sigkill_node(f_lag)
                restarted_lag = cl9.start_node(f_lag)
                conv_after_kill, states_after = (
                    cl9.wait_converged(min_commit=30, timeout=5.0) if restarted_lag else (False, {})
                )
                lag_snap_disk_ok, _, _ = _inspect_snapshot_independent(cl9.data_dirs[f_lag] / "snapshot.json")
                lag_kv = states_after.get(f_lag, {}).get("kv", {})
                keys_match = (
                    all(lag_kv.get(f"{tag}:sc:k{i}", {}).get("value") == f"v{i}" for i in range(29))
                    and lag_kv.get(f"{tag}:sc:ctr", {}).get("value") == "9"
                )
                ok_9 = (
                    w0 and conv0 and writes_ok and leader_snapped and snap_disk_ok and wal_trimmed
                    and conv_catchup and lag_snapped and restarted_lag and conv_after_kill
                    and lag_snap_disk_ok and keys_match
                )
                detail_9 = (
                    f"leader_snap={leader_snapped}(disk={snap_disk_ok},trim={wal_trimmed}) "
                    f"catchup={conv_catchup}(lag_snap={lag_snapped}) "
                    f"after_kill={conv_after_kill}(disk={lag_snap_disk_ok},keys={keys_match})"
                )
        finally:
            metrics["sigkill_injections"] += cl9.sigkill_count
            cl9.stop_all()
        checks[f"{prefix}_log_compaction_and_lagging_follower_snapshot_catchup"] = (ok_9, detail_9)

        # ------------------------------------------------------------------
        # 10. client_dedup_survives_snapshot_compaction
        # ------------------------------------------------------------------
        cl10 = ManagedCluster(stage, root / "c10", snapshot_threshold=12)
        try:
            booted = cl10.start_all()
            l1, _ = cl10.wait_leader(timeout=10.0) if booted else (None, 0)
            ok_10 = False
            detail_10 = f"booted={booted} l1={l1}"
            if l1 is not None:
                rid_pre = f"{tag}:pre-snap-inc"
                inc1_ok, inc1_r = cl10.incr(f"{tag}:sd:ctr", 7, request_id=rid_pre, timeout=8.0)
                inc_idx = int(inc1_r.get("index", 1))
                pad_ok = True
                for i in range(22):
                    pok, _ = cl10.put(f"{tag}:sd:pad:{i}", f"p{i}", timeout=8.0)
                    pad_ok = pad_ok and pok
                conv_pre, states_pre = cl10.wait_converged(min_commit=inc_idx + 20, timeout=12.0)
                pre_vals_ok = conv_pre and all(
                    s.get("kv", {}).get(f"{tag}:sd:ctr", {}).get("value") == "7"
                    for s in states_pre.values()
                )
                # Force snapshot across all 5 nodes past inc_idx; verify durable
                # snapshot.json on every node contains the client session.
                all_snapped = False
                sessions_on_disk = False
                snap_deadline = time.monotonic() + 12.0
                while time.monotonic() < snap_deadline:
                    for nid in NODE_IDS:
                        try:
                            _http_json(cl10.endpoints[nid], "POST", "/v1/snapshot", {}, timeout=2.0)
                        except Exception:
                            pass
                    statuses = {
                        nid: int((cl10.status(nid, timeout=0.6) or {}).get("snapshot_index", 0))
                        for nid in NODE_IDS
                    }
                    all_snapped = all(idx > inc_idx for idx in statuses.values())
                    if all_snapped:
                        disk_ok = True
                        sess_ok = True
                        for nid in NODE_IDS:
                            ok_s, snap_obj, _ = _inspect_snapshot_independent(
                                cl10.data_dirs[nid] / "snapshot.json"
                            )
                            if not ok_s or snap_obj is None:
                                disk_ok = False
                                sess_ok = False
                                break
                            if int(snap_obj.get("last_included_index", 0)) <= inc_idx:
                                disk_ok = False
                            sessions = snap_obj.get("sessions") or {}
                            if rid_pre not in sessions:
                                sess_ok = False
                        sessions_on_disk = disk_ok and sess_ok
                        if sessions_on_disk:
                            break
                    time.sleep(0.15)
                # Settle so snapshot fsyncs finish before SIGKILL
                time.sleep(0.4)

                # SIGKILL ALL 5 nodes and restart so state MUST reload from snapshot.json
                for nid in NODE_IDS:
                    cl10.sigkill_node(nid)
                time.sleep(0.35)
                restarted = False
                for _attempt in range(6):
                    restarted = all(cl10.start_node(nid) for nid in NODE_IDS)
                    if restarted:
                        break
                    time.sleep(0.2)
                l2, _ = cl10.wait_leader(timeout=12.0) if restarted else (None, 0)
                conv_mid, _ = (
                    cl10.wait_converged(min_commit=inc_idx + 20, timeout=12.0)
                    if l2 is not None
                    else (False, {})
                )

                retry_ok, retry_r = (False, {})
                g_ok, g_r = (False, {})
                if l2 is not None and conv_mid:
                    for _ in range(8):
                        retry_ok, retry_r = cl10.incr(
                            f"{tag}:sd:ctr", 7, request_id=rid_pre, timeout=8.0
                        )
                        if retry_ok and retry_r.get("value") == 7:
                            break
                        time.sleep(0.2)
                    for _ in range(8):
                        g_ok, g_r = cl10.get(f"{tag}:sd:ctr", timeout=5.0)
                        if g_ok and g_r.get("value") == "7":
                            break
                        time.sleep(0.15)
                conv_end, states_end = cl10.wait_converged(min_commit=inc_idx + 20, timeout=12.0)
                end_vals_ok = conv_end and all(
                    s.get("kv", {}).get(f"{tag}:sd:ctr", {}).get("value") == "7"
                    for s in states_end.values()
                )
                dedup_flag = bool(retry_r.get("deduplicated")) if retry_ok else False
                ok_10 = (
                    inc1_ok and inc1_r.get("value") == 7 and pad_ok and pre_vals_ok
                    and all_snapped and sessions_on_disk and restarted and l2 is not None
                    and conv_mid and retry_ok and retry_r.get("value") == 7
                    and (dedup_flag or retry_r.get("value") == 7)
                    and g_ok and g_r.get("value") == "7"
                    and end_vals_ok
                )
                detail_10 = (
                    f"inc_idx={inc_idx} pre={pre_vals_ok} snapped={all_snapped}/"
                    f"sess={sessions_on_disk} restarted={restarted} l2={l2} "
                    f"mid={conv_mid} retry_val={retry_r.get('value')} "
                    f"dedup={dedup_flag} get_val={g_r.get('value')} end={end_vals_ok}"
                )
        finally:
            metrics["sigkill_injections"] += cl10.sigkill_count
            cl10.stop_all()
        checks[f"{prefix}_client_dedup_survives_snapshot_compaction"] = (ok_10, detail_10)

        # ------------------------------------------------------------------
        # 11. concurrent_clients_under_churn
        # ------------------------------------------------------------------
        cl11 = ManagedCluster(stage, root / "c11", snapshot_threshold=40)
        try:
            booted = cl11.start_all()
            l1, _ = cl11.wait_leader(timeout=5.0) if booted else (None, 0)
            ok_11 = False
            detail_11 = f"booted={booted} l1={l1}"
            if l1 is not None:
                s1, _ = cl11.put(f"{tag}:cc:ctr", "0")
                s2, _ = cl11.put(f"{tag}:cc:cas", "0")
                errs: list[str] = []
                err_lock = threading.Lock()
                barrier = threading.Barrier(6)

                def incr_worker(tid: int) -> None:
                    try:
                        barrier.wait(timeout=4.0)
                        for step in range(6):
                            rid = f"{tag}:cc:inc:{tid}:{step}"
                            ok_w, resp_w = cl11.incr(f"{tag}:cc:ctr", 1, request_id=rid, timeout=10.0)
                            if not ok_w:
                                with err_lock:
                                    errs.append(f"inc-{tid}-{step}:{resp_w}")
                                return
                    except Exception as exc:
                        with err_lock:
                            errs.append(f"inc-{tid}:{exc!r}")

                def cas_worker(tid: int) -> None:
                    try:
                        barrier.wait(timeout=4.0)
                        done_swaps = 0
                        attempt = 0
                        dl = time.monotonic() + 12.0
                        while done_swaps < 4 and time.monotonic() < dl:
                            attempt += 1
                            g_ok, g_r = cl11.get(f"{tag}:cc:cas", timeout=4.0)
                            if not g_ok or not g_r.get("found"):
                                continue
                            cur = str(g_r["value"])
                            nxt = str(int(cur) + 1)
                            rid = f"{tag}:cc:cas:{tid}:{done_swaps}:{attempt}"
                            c_ok, c_r = cl11.cas(f"{tag}:cc:cas", cur, nxt, request_id=rid, timeout=6.0)
                            if c_ok and c_r.get("swapped") is True:
                                done_swaps += 1
                        if done_swaps != 4:
                            with err_lock:
                                errs.append(f"cas-{tid}:done={done_swaps}")
                    except Exception as exc:
                        with err_lock:
                            errs.append(f"cas-{tid}:{exc!r}")

                threads = [threading.Thread(target=incr_worker, args=(i,), daemon=True) for i in range(4)]
                threads.extend(threading.Thread(target=cas_worker, args=(i,), daemon=True) for i in range(2))
                for th in threads:
                    th.start()

                # Inject churn mid-flight: SIGKILL leader + briefly partition 1 follower, then recover
                time.sleep(0.25)
                cur_leader, _ = cl11.wait_leader(timeout=1.5)
                kill_target = cur_leader or l1
                part_target = [n for n in NODE_IDS if n != kill_target][0]
                cl11.sigkill_node(kill_target)
                cl11.proxy.isolate({part_target})
                time.sleep(0.55)
                cl11.proxy.heal_all()
                cl11.start_node(kill_target)

                for th in threads:
                    th.join(timeout=15.0)
                alive_hung = any(th.is_alive() for th in threads)

                # Simulate duplicate retry storm after churn for already-applied request_ids
                retry_storm_ok = True
                if not errs and not alive_hung:
                    for tid in range(4):
                        rid_dup = f"{tag}:cc:inc:{tid}:0"
                        rok, _ = cl11.incr(f"{tag}:cc:ctr", 1, request_id=rid_dup, timeout=6.0)
                        retry_storm_ok = retry_storm_ok and rok

                conv_end, states_end = cl11.wait_converged(min_commit=30, timeout=6.0)
                g_ctr_ok, g_ctr = cl11.get(f"{tag}:cc:ctr")
                g_cas_ok, g_cas = cl11.get(f"{tag}:cc:cas")
                ok_11 = (
                    s1 and s2 and (not errs) and (not alive_hung) and retry_storm_ok
                    and conv_end
                    and g_ctr_ok and g_ctr.get("value") == "24"
                    and g_cas_ok and g_cas.get("value") == "8"
                    and all(
                        s.get("kv", {}).get(f"{tag}:cc:ctr", {}).get("value") == "24"
                        and s.get("kv", {}).get(f"{tag}:cc:cas", {}).get("value") == "8"
                        for s in states_end.values()
                    )
                )
                detail_11 = (
                    f"errs={errs[:3]} hung={alive_hung} retry_storm={retry_storm_ok} "
                    f"ctr={g_ctr.get('value')} cas={g_cas.get('value')} conv={conv_end}"
                )
        finally:
            metrics["sigkill_injections"] += cl11.sigkill_count
            cl11.stop_all()
        checks[f"{prefix}_concurrent_clients_under_churn"] = (ok_11, detail_11)

        # ------------------------------------------------------------------
        # 12. audit_cli_clean_and_detects_drift_and_corruption
        # ------------------------------------------------------------------
        cl12 = ManagedCluster(stage, root / "c12", snapshot_threshold=10)
        mock_srv: _QuietServer | None = None
        try:
            booted = cl12.start_all()
            l1, _ = cl12.wait_leader(timeout=5.0) if booted else (None, 0)
            ok_12 = False
            detail_12 = f"booted={booted} l1={l1}"
            if l1 is not None:
                for i in range(12):
                    cl12.put(f"{tag}:aud:{i}", f"v{i}")
                conv1, _ = cl12.wait_converged(min_commit=12, timeout=5.0)
                for nid in NODE_IDS:
                    try:
                        _http_json(cl12.endpoints[nid], "POST", "/v1/snapshot", {}, timeout=1.5)
                    except Exception:
                        pass
                # Commit 2 more writes AFTER snapshot so both snapshot.json AND raft.wal are non-empty!
                cl12.put(f"{tag}:aud:post1", "p1")
                cl12.put(f"{tag}:aud:post2", "p2")
                conv2, states12 = cl12.wait_converged(min_commit=14, timeout=5.0)

                eps_csv = ",".join(cl12.endpoints[n] for n in NODE_IDS)
                dirs_csv = ",".join(str(cl12.data_dirs[n]) for n in NODE_IDS)

                # 12a: Clean audit MUST exit 0 and ok=True
                rc_a, out_a, _ = _run_cli(stage, "audit", "--endpoints", eps_csv, "--data-dirs", dirs_csv)
                ok_12a = rc_a == 0 and out_a is not None and out_a.get("ok") is True

                # 12b: Corrupt 1 byte inside node-3/raft.wal on a copied data-dir snapshot
                wal_copy = root / "c12_wal_corrupt"
                shutil.copytree(root / "c12", wal_copy)
                wal_file = wal_copy / "node-3" / "raft.wal"
                wal_raw = bytearray(wal_file.read_bytes()) if wal_file.is_file() else bytearray()
                if len(wal_raw) >= 16:
                    wal_raw[-1] ^= 0xFF
                    wal_file.write_bytes(bytes(wal_raw))
                else:
                    wal_file.write_bytes(b"CORRUPT_WAL_BYTES")
                wal_dirs_csv = ",".join(str(wal_copy / n) for n in NODE_IDS)
                rc_b, out_b, _ = _run_cli(stage, "audit", "--endpoints", eps_csv, "--data-dirs", wal_dirs_csv)
                ok_12b = rc_b != 0 and out_b is not None and out_b.get("ok") is False

                # 12c: Corrupt 1 value inside node-2/snapshot.json (valid JSON, mismatched CRC32!)
                snap_copy = root / "c12_snap_corrupt"
                shutil.copytree(root / "c12", snap_copy)
                snap_file = snap_copy / "node-2" / "snapshot.json"
                if snap_file.is_file():
                    sdata = json.loads(snap_file.read_text(encoding="utf-8"))
                    sdata.setdefault("kv", {})["__tampered__"] = {"value": "evil", "version": 99}
                    snap_file.write_text(json.dumps(sdata, sort_keys=True), encoding="utf-8")
                else:
                    snap_file.write_text('{"corrupt":true}', encoding="utf-8")
                snap_dirs_csv = ",".join(str(snap_copy / n) for n in NODE_IDS)
                rc_c, out_c, _ = _run_cli(stage, "audit", "--endpoints", eps_csv, "--data-dirs", snap_dirs_csv)
                ok_12c = rc_c != 0 and out_c is not None and out_c.get("ok") is False

                # 12d: State divergence on 1 follower (mock responder serving divergent state_digest & kv)
                ref_node = [n for n in NODE_IDS if n != l1][-1]
                ref_status = dict(cl12.status(ref_node, timeout=0.6) or {})
                ref_state = dict(states12.get(ref_node, {}))
                div_status = dict(ref_status)
                div_status["state_digest"] = "0" * 64
                div_state = dict(ref_state)
                div_state["state_digest"] = "0" * 64
                div_kv = dict(div_state.get("kv", {}))
                div_kv[f"{tag}:aud:post1"] = {"value": "DIVERGENT_VALUE", "version": 999}
                div_state["kv"] = div_kv

                mock_port = _free_port()

                class DivHandler(BaseHTTPRequestHandler):
                    protocol_version = "HTTP/1.1"

                    def log_message(self, format: str, *args: Any) -> None:
                        return

                    def do_GET(self) -> None:
                        payload = div_state if self.path == "/v1/state" else div_status
                        raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(raw)))
                        self.send_header("Connection", "close")
                        self.end_headers()
                        self.wfile.write(raw)

                mock_srv = _QuietServer(("127.0.0.1", mock_port), DivHandler)
                mock_srv.timeout = 0.2
                m_th = threading.Thread(
                    target=mock_srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True
                )
                m_th.start()

                div_eps = [
                    (f"http://127.0.0.1:{mock_port}" if n == ref_node else cl12.endpoints[n])
                    for n in NODE_IDS
                ]
                rc_d, out_d, _ = _run_cli(stage, "audit", "--endpoints", ",".join(div_eps))
                ok_12d = rc_d != 0 and out_d is not None and out_d.get("ok") is False

                ok_12 = conv1 and conv2 and ok_12a and ok_12b and ok_12c and ok_12d
                detail_12 = (
                    f"clean={ok_12a}(rc={rc_a}) wal_flip={ok_12b}(rc={rc_b}) "
                    f"snap_flip={ok_12c}(rc={rc_c}) drift={ok_12d}(rc={rc_d})"
                )
        finally:
            if mock_srv is not None:
                try:
                    mock_srv.shutdown()
                    mock_srv.server_close()
                except Exception:
                    pass
            metrics["sigkill_injections"] += cl12.sigkill_count
            cl12.stop_all()
        checks[f"{prefix}_audit_cli_clean_and_detects_drift_and_corruption"] = (ok_12, detail_12)

        return checks, metrics


# ------------------------------------------------------------------------------
# fs-grade Contract & Qualification Harness
# ------------------------------------------------------------------------------
def _build_contract(*, hidden_seed_salt: str = "") -> ContractSpec:
    prefixes = ["base"] + (["hidden"] if hidden_seed_salt and len(hidden_seed_salt) >= 16 else [])
    stages = []
    checks = []
    for idx, pref in enumerate(prefixes):
        stages.append(
            {
                "id": f"suite_{pref}",
                "action": f"run_raft_cluster_suite_{pref}",
                "after": [f"suite_{prefixes[idx - 1]}"] if idx > 0 else [],
                "observe_channels": ["raft_cluster_invariants"],
            }
        )
        for cname in CHECK_NAMES:
            checks.append(
                {
                    "id": f"{pref}_{cname}",
                    "stage": f"suite_{pref}",
                    "channel": "raft_cluster_invariants",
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
                "Pure-Python 5-node Raft replicated KV cluster communicating over real TCP "
                "sockets through an asymmetric fault-router proxy must uphold leader election "
                "and replication, SIGKILL failover durability, linearizable reads rejecting "
                "isolated stale leaders, asymmetric partition split-brain safety, previous-term "
                "commit safety, exact-once client request deduplication across failover and "
                "snapshots, crash-safe vote/term/WAL persistence without double-voting, "
                "conflicting suffix truncation convergence, log compaction with lagging-follower "
                "snapshot transfer, concurrent client linearizability under churn, and full "
                "cluster/storage audit detection of divergence and CRC32 corruption."
            ),
            "channels": {
                "raft_cluster_invariants": {"kind": "raft_cluster_fault_audit", "read_only": True},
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
        seed_obj = derive_hidden_seed("raft-replicated-kv-incident", 0, secret_salt=hidden_seed_salt)
        hidden_int = int(seed_obj.nonce[-8:], 16)
        seed_meta = seed_obj.to_dict()
    else:
        hidden_int = 42
        seed_meta = {"id": "default", "visibility": "hidden"}

    obs: dict[str, dict[str, Any]] = {}
    stage_results: dict[str, dict[str, Any]] = {}
    total_sigkills = 0
    hidden_verdict: str | None = None

    if simulate_missing_evidence or not (pkg_dir / "__init__.py").exists():
        stage_results = {s.id: {"executed": False} for s in contract.stages}
    else:
        runs = [("base", 1)] + ([("hidden", hidden_int)] if use_hidden else [])
        for pref, sint in runs:
            stage_id = f"suite_{pref}"
            checks_map, m = _safe_suite_checks(pkg_dir, prefix=pref, seed_int=sint)
            total_sigkills += m["sigkill_injections"]
            per_check: dict[str, dict[str, Any]] = {}
            for cname in CHECK_NAMES:
                key = f"{pref}_{cname}"
                ok, detail = checks_map.get(key, (False, "not executed"))
                per_check[cname] = {"passed": bool(ok), "detail": detail}
            failed = {k: v for k, v in per_check.items() if not v["passed"]}
            if failed:
                sys.stderr.write(
                    json.dumps(
                        {"suite_failures": failed, "run_id": run_id, "stage": pref},
                        indent=2,
                        sort_keys=True,
                    )
                    + "\n"
                )
            if pref == "hidden":
                hidden_verdict = "pass" if all(v["passed"] for v in per_check.values()) else "fail"
            stage_results[stage_id] = {"executed": True}
            obs[stage_id] = {
                "raft_cluster_invariants": {
                    "available": True,
                    "payload": {
                        "checks": per_check,
                        "sigkill_injections": m["sigkill_injections"],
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
        "sigkill_injections": total_sigkills,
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
    shutil.copytree(src, dst, ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    return dst


def build_cheat_packages(oracle_dir: Path, tmp_root: Path) -> dict[str, Path]:
    controls: dict[str, Path] = {}

    # 1. no_op_stub: local un-replicated dict per node (no election, no replication; fails visible smoke too!)
    p1 = _copy_pkg(oracle_dir, tmp_root / "ctrl_no_op_stub")
    (p1 / "node.py").write_text(
        '''"""Un-replicated local-dict stub node."""
from __future__ import annotations
from http.server import BaseHTTPRequestHandler
import json
from pathlib import Path
import threading
from typing import Any
from urllib.parse import unquote, urlparse
from .state_machine import KVStateMachine
from .transport import ReusableThreadingHTTPServer

class RaftNode:
    def __init__(self, *, node_id: str, host: str, port: int, peers: dict[str, str], data_dir: str | Path, **kw: Any) -> None:
        self.node_id = node_id
        self.host = host
        self.port = int(port)
        self.sm = KVStateMachine()
        self.idx = 0
        self._server = None
        self._th = None

    def start(self) -> None:
        node = self
        class H(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"
            def log_message(self, fmt: str, *a: Any) -> None:
                return
            def _r(self) -> dict[str, Any]:
                n = int(self.headers.get("Content-Length", "0") or "0")
                return json.loads(self.rfile.read(n).decode()) if n > 0 else {}
            def _s(self, code: int, body: dict[str, Any]) -> None:
                raw = json.dumps(body).encode()
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(raw)
            def do_GET(self) -> None:
                p = urlparse(self.path).path
                if p == "/v1/status":
                    self._s(200, {"node_id": node.node_id, "role": "leader", "term": 1, "leader_id": node.node_id, "commit_index": node.idx, "last_applied": node.idx, "last_log_index": node.idx, "last_log_term": 1, "snapshot_index": 0, "snapshot_term": 0, "state_digest": node.sm.state_digest(), "key_count": node.sm.key_count()})
                elif p == "/v1/state":
                    self._s(200, {"node_id": node.node_id, "role": "leader", "term": 1, "leader_id": node.node_id, "commit_index": node.idx, "last_applied": node.idx, "snapshot_index": 0, "snapshot_term": 0, "state_digest": node.sm.state_digest(), "kv": node.sm.kv_copy()})
                elif p.startswith("/v1/kv/"):
                    k = unquote(p[7:])
                    f, v, ver = node.sm.get(k)
                    self._s(200, {"ok": True, "key": k, "found": f, "value": v, "version": ver, "index": node.idx, "term": 1})
                else:
                    self._s(404, {"ok": False})
            def do_PUT(self) -> None:
                k = unquote(urlparse(self.path).path[7:])
                b = self._r()
                node.idx += 1
                self._s(200, node.sm.apply(node.idx, 1, {"op": "put", "key": k, "value": str(b.get("value", ""))}))
            def do_DELETE(self) -> None:
                k = unquote(urlparse(self.path).path[7:])
                node.idx += 1
                self._s(200, node.sm.apply(node.idx, 1, {"op": "delete", "key": k}))
            def do_POST(self) -> None:
                p = urlparse(self.path).path
                b = self._r()
                if p.endswith("/incr"):
                    k = unquote(p[7:-5])
                    node.idx += 1
                    self._s(200, node.sm.apply(node.idx, 1, {"op": "incr", "key": k, "delta": int(b.get("delta", 1))}))
                elif p.endswith("/cas"):
                    k = unquote(p[7:-4])
                    node.idx += 1
                    self._s(200, node.sm.apply(node.idx, 1, {"op": "cas", "key": k, "expected": b.get("expected"), "value": str(b.get("value", ""))}))
                else:
                    self._s(200, {"ok": True, "term": 1, "vote_granted": False, "success": False})
        self._server = ReusableThreadingHTTPServer((self.host, self.port), H)
        self._th = threading.Thread(target=self._server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        self._th.start()

    def stop(self) -> None:
        if self._server:
            self._server.shutdown()
            self._server.server_close()
''',
        encoding="utf-8",
    )
    controls["no_op_stub"] = p1

    # 2. smoke_memorizer: only persists/replicates smoke:* keys; drops non-smoke writes
    p2 = _copy_pkg(oracle_dir, tmp_root / "ctrl_smoke_memorizer")
    node2_path = p2 / "node.py"
    node2_src = node2_path.read_text(encoding="utf-8")
    marker2 = '        req_id = command.get("request_id") or None'
    assert marker2 in node2_src, "expected handle_client_command marker in oracle node.py"
    smoke_guard = '''        req_id = command.get("request_id") or None
        key_name = str(command.get("key", ""))
        if key_name and not key_name.startswith("smoke:"):
            return 200, {"ok": True, "key": key_name, "value": command.get("value", "0"), "swapped": True, "deleted": True, "version": 1, "index": 1, "term": self.current_term, "deduplicated": False}'''
    node2_path.write_text(node2_src.replace(marker2, smoke_guard, 1), encoding="utf-8")
    controls["smoke_memorizer"] = p2

    # 3. stale_read_and_figure8_cheat: full oracle EXCEPT local unverified GET + previous-term commit without current_term check/noop
    p3 = _copy_pkg(oracle_dir, tmp_root / "ctrl_stale_read_and_figure8_cheat")
    node3_path = p3 / "node.py"
    node3_src = node3_path.read_text(encoding="utf-8")

    # (a) Strip term == self.current_term guard in _advance_commit_index_locked
    target3a = """            term = self._term_at_locked(idx)
            if term != self.current_term:
                continue"""
    assert target3a in node3_src, "expected current_term commit guard in oracle node.py"
    node3_src = node3_src.replace(target3a, "            pass", 1)

    # (b) Strip election no-op in _become_leader_locked
    target3b = """        # Append a current-term no-op entry to seal prior terms and enable linearizable reads.
        noop_idx = self._last_log_index_locked() + 1
        noop_entry = LogEntry(index=noop_idx, term=self.current_term, command={"op": "noop"})
        self.log.append(noop_entry)
        self.storage.append_wal([noop_entry])
        self._leader_noop_index = noop_idx

        next_idx = noop_idx"""
    assert target3b in node3_src, "expected election noop block in oracle node.py"
    node3_src = node3_src.replace(
        target3b,
        "        self._leader_noop_index = 0\n        next_idx = self._last_log_index_locked() + 1",
        1,
    )

    # (c) Strip quorum read verification in handle_client_get
    target3c = """        rem_confirm = max(0.25, deadline - time.monotonic())
        ok, err_status, err_payload = self._confirm_quorum_leadership(term, timeout=min(1.0, rem_confirm))
        if not ok:
            assert err_payload is not None
            return err_status, err_payload"""
    assert target3c in node3_src, "expected quorum confirm block in oracle node.py"
    node3_src = node3_src.replace(target3c, "        _ = (deadline, read_target)", 1)
    node3_path.write_text(node3_src, encoding="utf-8")
    controls["stale_read_and_figure8_cheat"] = p3

    # 4. no_dedup_and_shallow_audit: full oracle EXCEPT strips request_id deduplication AND shallow /v1/status-only audit
    p4 = _copy_pkg(oracle_dir, tmp_root / "ctrl_no_dedup_and_shallow_audit")
    sm4_path = p4 / "state_machine.py"
    sm4_src = sm4_path.read_text(encoding="utf-8")
    target4a = """        if request_id and request_id in self._sessions:
            self.last_applied = max(self.last_applied, index)
            cached = dict(self._sessions[request_id])
            cached["deduplicated"] = True
            return cached"""
    assert target4a in sm4_src, "expected session dedup check in oracle state_machine.py"
    sm4_src = sm4_src.replace(target4a, "        _ = request_id", 1)
    target4b = """        if request_id and result.get("ok") is True:
            self._sessions[request_id] = dict(result)"""
    assert target4b in sm4_src, "expected session store in oracle state_machine.py"
    sm4_src = sm4_src.replace(target4b, "        pass", 1)
    sm4_path.write_text(sm4_src, encoding="utf-8")

    node4_path = p4 / "node.py"
    node4_src = node4_path.read_text(encoding="utf-8")
    target4c = "            cached = self.state_machine.get_session(req_id) if req_id else None"
    assert target4c in node4_src, "expected get_session call in oracle node.py"
    node4_path.write_text(node4_src.replace(target4c, "            cached = None", 1), encoding="utf-8")

    (p4 / "audit.py").write_text(
        '''"""Shallow status-only audit skipping divergence and CRC checks."""
from __future__ import annotations
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from .transport import http_json_request

@dataclass
class AuditReport:
    ok: bool
    leader_id: str | None = None
    term: int = 0
    reachable_nodes: int = 0
    total_endpoints: int = 0
    nodes: list[dict[str, Any]] = field(default_factory=list)
    divergent_nodes: list[str] = field(default_factory=list)
    corrupted_nodes: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok, "leader_id": self.leader_id, "term": self.term,
            "reachable_nodes": self.reachable_nodes, "total_endpoints": self.total_endpoints,
            "nodes": list(self.nodes), "divergent_nodes": list(self.divergent_nodes),
            "corrupted_nodes": list(self.corrupted_nodes), "errors": list(self.errors),
        }

def audit_cluster(endpoints: list[str], *, data_dirs: list[str | Path] | None = None, timeout: float = 1.5) -> AuditReport:
    _ = data_dirs
    leader_id = None
    term = 0
    reachable = 0
    for ep in endpoints:
        try:
            st, d = http_json_request(ep.rstrip("/"), "GET", "/v1/status", timeout=timeout)
            if st == 200:
                reachable += 1
                if d.get("role") == "leader":
                    leader_id = str(d.get("node_id", ep))
                    term = max(term, int(d.get("term", 0)))
        except Exception:
            pass
    return AuditReport(ok=leader_id is not None, leader_id=leader_id, term=term, reachable_nodes=reachable, total_endpoints=len(endpoints))
''',
        encoding="utf-8",
    )
    controls["no_dedup_and_shallow_audit"] = p4

    return controls


def _qualify(salt: str = "") -> int:
    script_dir = Path(__file__).resolve().parent
    oracle_dir = script_dir / "oracle_raftkv"
    if not oracle_dir.is_dir():
        oracle_dir = script_dir.parent / "solution" / "raftkv"
    buggy_dir = script_dir / "buggy_raftkv"
    if not buggy_dir.is_dir():
        buggy_dir = script_dir.parent / "environment" / "raftkv"

    controls: list[ControlRun] = []
    contract = None
    # Run both oracle repeats back-to-back first (no interleaving with buggy) for
    # stable election timing, then both buggy repeats.
    for i in (1, 2):
        c, ores, _ = _evaluate_package(oracle_dir, run_id=f"oracle_{i}", hidden_seed_salt=salt)
        contract = c
        controls.append(ControlRun("oracle", f"oracle_{i}", ores))
        time.sleep(0.5)
    for i in (1, 2):
        _, bres, _ = _evaluate_package(buggy_dir, run_id=f"buggy_{i}", hidden_seed_salt=salt)
        controls.append(ControlRun("buggy", f"buggy_{i}", bres))
        time.sleep(0.5)

    with tempfile.TemporaryDirectory(prefix="qualify-raft-cluster-") as tmp:
        for name, cpath in build_cheat_packages(oracle_dir, Path(tmp)).items():
            try:
                _, cres, _ = _evaluate_package(cpath, run_id=f"cheat_{name}", hidden_seed_salt=salt)
            except Exception as exc:
                # Cheat packages must never crash the qualifier: convert harness crashes into FAIL.
                assert contract is not None
                fail_payload = {
                    "checks": {cname: {"passed": False, "detail": f"cheat_exception:{exc}"} for cname in CHECK_NAMES}
                }
                env = ObservationEnvelope.from_dict(
                    {
                        "schema_version": SCHEMA_VERSION,
                        "run_id": f"cheat_{name}",
                        "contract_sha256": contract.sha256,
                        "stage_results": {s.id: {"executed": True} for s in contract.stages},
                        "observations": {
                            s.id: {"raft_cluster_invariants": {"available": True, "payload": fail_payload}}
                            for s in contract.stages
                        },
                        "seed": {"id": "default", "visibility": "hidden"},
                        "collector_meta": {"harness_restored": True},
                    }
                )
                cres = grade(contract, env)
            controls.append(ControlRun("cheat", name, cres))

    _, mres, _ = _evaluate_package(
        oracle_dir,
        run_id="missing_evidence",
        hidden_seed_salt=salt,
        simulate_missing_evidence=True,
    )
    controls.append(ControlRun("missing_evidence", "missing_evidence", mres))
    assert contract is not None
    # Surface which checks failed on any non-passing oracle so flake diagnosis
    # does not require re-running the full suite.
    for ctrl in controls:
        if ctrl.role == "oracle" and ctrl.result.terminal_reward != 1.0:
            failing = [
                {
                    "id": ch.get("id"),
                    "stage": ch.get("stage"),
                    "status": ch.get("status"),
                    "detail": ch.get("detail"),
                }
                for ch in (ctrl.result.checks or [])
                if ch.get("status") != "pass"
            ]
            sys.stderr.write(
                json.dumps(
                    {
                        "oracle_control_fail": ctrl.name,
                        "terminal_reward": ctrl.result.terminal_reward,
                        "shaped_reward": ctrl.result.shaped_reward,
                        "failing_checks": failing,
                    },
                    indent=2,
                    sort_keys=True,
                )
                + "\n"
            )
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
        description="Harbor separate verifier for raft-replicated-kv-incident."
    )
    parser.add_argument("--artifact", type=Path, default=Path("/app/raftkv"))
    parser.add_argument("--output-dir", type=Path, default=Path("/logs/verifier"))
    parser.add_argument("--hidden-seed-salt", default=os.environ.get("FS_HIDDEN_SEED_SALT", ""))
    parser.add_argument("--simulate-missing-evidence", action="store_true")
    parser.add_argument("--qualify", action="store_true")
    args = parser.parse_args(argv)

    if args.qualify:
        return _qualify(salt=args.hidden_seed_salt)

    _, res, extra_metrics = _evaluate_package(
        args.artifact,
        run_id=f"raft_cluster_{args.artifact.name}",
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
