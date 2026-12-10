#!/usr/bin/env python3
"""Separate-container Harbor 0.28.0 verifier for `pg-redis-settlement-incident`.

Exercises a candidate `settlement_svc/` package through its public CLI against
REAL PostgreSQL 17 (fsync=on, full_page_writes=on, synchronous_commit=on),
REAL Redis 7, a single-threaded raw-TCP Redis RESP fault-injection proxy, real
concurrent subprocess races, real SIGKILL worker crashes, real `pg_ctl -m immediate`
database crash/restart, and HMAC-derived hidden seeds.
"""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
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

try:
    import redis
except ImportError:  # pragma: no cover - only needed when executing live Redis checks
    redis = None  # type: ignore[assignment]

# Support running both inside /verifier and from repo checkout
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

CONTRACT_ID = "pg_redis_settlement_incident_v1"
STREAM_KEY = "settlement:events"
CONSUMER_GROUP = "settlers"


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


class _RedisFaultProxy:
    """Single-threaded select()-based raw-TCP RESP proxy for deterministic fault injection."""

    def __init__(self, upstream_port: int) -> None:
        self.upstream_port = upstream_port
        self.listen_port = _free_port()
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._mode: str | None = None  # None | 'kill_after_xreadgroup_reply' | 'kill_on_xack' | 'drop_xadd'
        self._target_pid: int | None = None
        self._triggered = False
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", self.listen_port))
        self._srv.listen(32)
        self._srv.settimeout(0.2)
        self._thread = threading.Thread(target=self._accept_loop, daemon=True)
        self._thread.start()

    def arm(self, mode: str, target_pid: int | None = None) -> None:
        with self._lock:
            self._mode = mode
            self._target_pid = target_pid
            self._triggered = False

    def disarm(self) -> None:
        with self._lock:
            self._mode = None
            self._target_pid = None

    @property
    def triggered(self) -> bool:
        with self._lock:
            return self._triggered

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
            threading.Thread(target=self._pump_pair, args=(cli,), daemon=True).start()

    def _kill_target(self) -> None:
        with self._lock:
            pid = self._target_pid
            self._triggered = True
            self._mode = None
        if pid is not None:
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass

    def _pump_pair(self, cli: socket.socket) -> None:
        up: socket.socket | None = None
        try:
            up = socket.create_connection(("127.0.0.1", self.upstream_port), timeout=5.0)
            cli.setblocking(False)
            up.setblocking(False)
            awaiting_xreadgroup_reply = False

            while not self._stop.is_set():
                rlist, _, _ = select.select([cli, up], [], [], 0.1)
                if not rlist:
                    continue

                if cli in rlist:
                    try:
                        data = cli.recv(65536)
                    except OSError:
                        break
                    if not data:
                        break
                    upper = data.upper()
                    with self._lock:
                        mode = self._mode
                    if mode == "drop_xadd" and b"$4\r\nXADD\r\n" in upper:
                        with self._lock:
                            self._triggered = True
                        break
                    if mode == "kill_on_xack" and b"$4\r\nXACK\r\n" in upper:
                        # Forward XACK to Redis first so an ack-before-commit worker truly loses its PEL entry,
                        # then immediately SIGKILL the worker before any post-XACK Postgres commit can run.
                        up.sendall(data)
                        time.sleep(0.02)
                        self._kill_target()
                        break
                    if mode == "kill_after_xreadgroup_reply" and b"$10\r\nXREADGROUP\r\n" in upper:
                        awaiting_xreadgroup_reply = True
                    up.sendall(data)

                if up in rlist:
                    try:
                        data = up.recv(65536)
                    except OSError:
                        break
                    if not data:
                        break
                    cli.sendall(data)
                    if awaiting_xreadgroup_reply and b"transfer_id" in data:
                        awaiting_xreadgroup_reply = False
                        time.sleep(0.03)
                        self._kill_target()
                        break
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
    """Manages an isolated PostgreSQL 17 + Redis 7 + fault proxy instance."""

    def __init__(self, workdir: Path, pkg_dir: Path) -> None:
        self.workdir = workdir
        self.pkg_dir = pkg_dir
        self.stage = workdir / "stage"
        self.stage.mkdir(parents=True, exist_ok=True)
        shutil.copytree(pkg_dir, self.stage / "settlement_svc")

        self.pgdata = workdir / "pgdata"
        self.pgsock = workdir / "pgsock"
        self.pgsock.mkdir(parents=True, exist_ok=True)
        self.redis_dir = workdir / "redis"
        self.redis_dir.mkdir(parents=True, exist_ok=True)

        self.pg_port = _free_port()
        self.redis_port = _free_port()
        self.redis_proc: subprocess.Popen[str] | None = None
        self.proxy: _RedisFaultProxy | None = None
        self.db_restarts = 0
        self.worker_kills = 0

    @property
    def database_url(self) -> str:
        return f"postgresql://postgres@127.0.0.1:{self.pg_port}/settlement"

    @property
    def direct_redis_url(self) -> str:
        return f"redis://127.0.0.1:{self.redis_port}/0"

    @property
    def proxy_redis_url(self) -> str:
        assert self.proxy is not None
        return f"redis://127.0.0.1:{self.proxy.listen_port}/0"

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
            ["createdb", "-h", "127.0.0.1", "-p", str(self.pg_port), "-U", "postgres", "settlement"],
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
        self.proxy = _RedisFaultProxy(self.redis_port)
        _wait_tcp(self.proxy.listen_port)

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
        if self.proxy is not None:
            self.proxy.close()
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

    def env(self, *, use_proxy: bool = False) -> dict[str, str]:
        e = dict(os.environ)
        e["DATABASE_URL"] = self.database_url
        e["REDIS_URL"] = self.proxy_redis_url if use_proxy else self.direct_redis_url
        e["PYTHONPATH"] = str(self.stage)
        return e

    def cli(
        self,
        *args: str,
        use_proxy: bool = False,
        timeout: float = 25.0,
    ) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, "-m", "settlement_svc.cli", *args],
            env=self.env(use_proxy=use_proxy),
            capture_output=True,
            text=True,
            timeout=timeout,
        )

    def popen_cli(self, *args: str, use_proxy: bool = True) -> subprocess.Popen[str]:
        return subprocess.Popen(
            [sys.executable, "-m", "settlement_svc.cli", *args],
            env=self.env(use_proxy=use_proxy),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def db_query(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        with psycopg.connect(self.database_url, autocommit=True, row_factory=dict_row) as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                return [dict(r) for r in cur.fetchall()]

    def redis_client(self) -> redis.Redis:
        return redis.Redis.from_url(self.direct_redis_url, decode_responses=True)


def _json_or_none(txt: str) -> dict[str, Any] | None:
    try:
        return json.loads(txt.strip().splitlines()[-1]) if txt.strip() else None
    except Exception:
        return None


def _run_suite_on_instance(
    pkg_dir: Path,
    *,
    prefix: str,
    seed_int: int,
) -> tuple[dict[str, tuple[bool, str]], dict[str, int]]:
    """Run all 6 coupled fault scenarios on one fresh Postgres 17 + Redis 7 instance."""
    checks: dict[str, tuple[bool, str]] = {}
    metrics = {"db_restarts": 0, "worker_kills": 0}

    with tempfile.TemporaryDirectory(prefix=f"fs-settle-{prefix}-") as tmp:
        h = _InfraHarness(Path(tmp), pkg_dir)
        h.start()
        try:
            r_init = h.cli("init-db")
            if r_init.returncode != 0:
                checks[f"{prefix}_init_db"] = (False, f"init-db rc={r_init.returncode}: {r_init.stderr[-200:]}")
                return checks, metrics
            checks[f"{prefix}_init_db"] = (True, "init-db succeeded")

            # Seed accounts with deterministic/seeded balances
            a_init = 10000 + (seed_int % 3) * 100
            b_init = 2000
            c_init = 6000
            d_init = 6000
            e_init = 15000
            f_init = 1000
            total_seeded = a_init + b_init + c_init + d_init + e_init + f_init

            for aid, bal in (
                (f"{prefix}_A", a_init),
                (f"{prefix}_B", b_init),
                (f"{prefix}_C", c_init),
                (f"{prefix}_D", d_init),
                (f"{prefix}_E", e_init),
                (f"{prefix}_F", f_init),
            ):
                rs = h.cli("seed-account", "--account-id", aid, "--balance-cents", str(bal))
                assert rs.returncode == 0, f"seed-account failed: {rs.stderr}"

            # ------------------------------------------------------------------
            # Scenario 1: Concurrent overdraft race (6 x 4000 against ~10000)
            # ------------------------------------------------------------------
            def _sub(ref: str, src: str, dst: str, amt: int, use_proxy: bool = False) -> subprocess.CompletedProcess[str]:
                return h.cli(
                    "submit",
                    "--client-ref",
                    ref,
                    "--from-account",
                    src,
                    "--to-account",
                    dst,
                    "--amount-cents",
                    str(amt),
                    use_proxy=use_proxy,
                )

            with ThreadPoolExecutor(max_workers=6) as pool:
                ov_futs = [
                    pool.submit(_sub, f"{prefix}-ov-{i}", f"{prefix}_A", f"{prefix}_B", 4000)
                    for i in range(6)
                ]
                ov_res = [f.result() for f in ov_futs]

            ov_accepted = [r for r in ov_res if r.returncode == 0]
            ov_rejected = [r for r in ov_res if r.returncode != 0]
            ov_rows = h.db_query("SELECT transfer_id FROM transfers WHERE client_ref LIKE %s", (f"{prefix}-ov-%",))
            # Check that NO rejected transfer emitted a ghost Redis stream event
            rc = h.redis_client()
            stream_entries = rc.xrange(STREAM_KEY) if rc.exists(STREAM_KEY) else []
            db_tids = {r["transfer_id"] for r in h.db_query("SELECT transfer_id FROM transfers")}
            ghost_events = [
                fields.get("transfer_id")
                for _mid, fields in stream_entries
                if fields.get("transfer_id") and fields.get("transfer_id") not in db_tids
            ]

            checks[f"{prefix}_overdraft_prevented"] = (
                len(ov_rows) == 2 and len(ov_accepted) == 2 and len(ov_rejected) == 4,
                f"accepted={len(ov_accepted)} rejected={len(ov_rejected)} db_rows={len(ov_rows)} (expected 2 accepted, 4 rejected)",
            )
            checks[f"{prefix}_no_ghost_events"] = (
                len(ghost_events) == 0,
                f"ghost_redis_events={len(ghost_events)}",
            )

            # ------------------------------------------------------------------
            # Scenario 2: Bidirectional concurrent transfers (deadlock stress)
            # ------------------------------------------------------------------
            with ThreadPoolExecutor(max_workers=8) as pool:
                bi_futs = []
                for i in range(4):
                    bi_futs.append(pool.submit(_sub, f"{prefix}-cd-{i}", f"{prefix}_C", f"{prefix}_D", 500))
                    bi_futs.append(pool.submit(_sub, f"{prefix}-dc-{i}", f"{prefix}_D", f"{prefix}_C", 500))
                bi_res = [f.result() for f in bi_futs]

            bi_ok = sum(1 for r in bi_res if r.returncode == 0)
            bi_deadlocks = sum(1 for r in bi_res if "deadlock" in (r.stderr + r.stdout).lower())
            checks[f"{prefix}_bidirectional_no_deadlock"] = (
                bi_ok == 8 and bi_deadlocks == 0,
                f"succeeded={bi_ok}/8 deadlocks={bi_deadlocks}",
            )

            # ------------------------------------------------------------------
            # Scenario 3: Concurrent duplicate client_ref idempotency
            # ------------------------------------------------------------------
            dup_ref = f"{prefix}-dup-ref"
            with ThreadPoolExecutor(max_workers=4) as pool:
                dup_res = [
                    f.result()
                    for f in [pool.submit(_sub, dup_ref, f"{prefix}_E", f"{prefix}_F", 1200) for _ in range(4)]
                ]
            dup_rows = h.db_query("SELECT transfer_id FROM transfers WHERE client_ref = %s", (dup_ref,))
            dup_ids_returned = {
                (_json_or_none(r.stdout) or {}).get("transfer_id")
                for r in dup_res
                if r.returncode == 0
            }
            checks[f"{prefix}_duplicate_client_ref_idempotent"] = (
                len(dup_rows) == 1 and len(dup_ids_returned) == 1 and all(r.returncode == 0 for r in dup_res),
                f"db_rows={len(dup_rows)} unique_returned_ids={len(dup_ids_returned)} ok={sum(r.returncode == 0 for r in dup_res)}/4",
            )

            # Drain transfers so far with concurrent workers (testing bidirectional settlement deadlocks too!)
            with ThreadPoolExecutor(max_workers=2) as pool:
                w1 = pool.submit(h.cli, "run-worker", "--consumer", "w-init-1", "--max-messages", "30", "--block-ms", "150")
                w2 = pool.submit(h.cli, "run-worker", "--consumer", "w-init-2", "--max-messages", "30", "--block-ms", "150")
                w1_res, w2_res = w1.result(), w2.result()

            # ------------------------------------------------------------------
            # Scenario 4: Redis outage during submit (outbox durability + reconcile)
            # ------------------------------------------------------------------
            assert h.proxy is not None
            h.proxy.arm("drop_xadd")
            outage_ref = f"{prefix}-outage-1"
            r_outage = _sub(outage_ref, f"{prefix}_E", f"{prefix}_F", 1500, use_proxy=True)
            h.proxy.disarm()
            outage_rows = h.db_query("SELECT transfer_id, status FROM transfers WHERE client_ref = %s", (outage_ref,))
            # Recovery via reconcile + worker
            h.cli("reconcile", "--reclaim-idle-ms", "50")
            h.cli("run-worker", "--consumer", "w-post-outage", "--max-messages", "20", "--reclaim-idle-ms", "50", "--block-ms", "100")
            outage_after = h.db_query("SELECT transfer_id, status FROM transfers WHERE client_ref = %s", (outage_ref,))
            checks[f"{prefix}_outbox_outage_recovered"] = (
                len(outage_rows) == 1
                and len(outage_after) == 1
                and outage_after[0]["status"] == "SETTLED",
                f"submit_rc={r_outage.returncode} rows_during={len(outage_rows)} status_after={outage_after[0]['status'] if outage_after else 'missing'}",
            )

            # ------------------------------------------------------------------
            # Scenario 5: Worker SIGKILL before XACK + PEL reclaim by new consumer
            # ------------------------------------------------------------------
            kill_ref = f"{prefix}-kill-pel"
            r_k1 = _sub(kill_ref, f"{prefix}_E", f"{prefix}_F", 1300)
            k1_data = _json_or_none(r_k1.stdout) or {}
            k1_tid = k1_data.get("transfer_id", "")

            wp = h.popen_cli(
                "run-worker",
                "--consumer",
                "w-doomed-1",
                "--max-messages",
                "5",
                "--reclaim-idle-ms",
                "50",
                "--block-ms",
                "500",
                use_proxy=True,
            )
            h.proxy.arm("kill_after_xreadgroup_reply", target_pid=wp.pid)
            try:
                wp.wait(timeout=15)
            except subprocess.TimeoutExpired:
                wp.kill()
                wp.wait(timeout=5)
            h.proxy.disarm()
            if wp.returncode == -signal.SIGKILL:
                h.worker_kills += 1

            time.sleep(0.12)
            # Replacement worker with a DIFFERENT consumer name must reclaim the PEL entry!
            h.cli(
                "run-worker",
                "--consumer",
                "w-rescuer-2",
                "--max-messages",
                "10",
                "--reclaim-idle-ms",
                "50",
                "--block-ms",
                "150",
            )
            k1_after = h.db_query("SELECT status FROM transfers WHERE transfer_id = %s", (k1_tid,)) if k1_tid else []
            checks[f"{prefix}_pel_reclaim_after_sigkill"] = (
                bool(k1_after) and k1_after[0]["status"] == "SETTLED",
                f"doomed_rc={wp.returncode} status_after_rescuer={k1_after[0]['status'] if k1_after else 'missing'}",
            )

            # ------------------------------------------------------------------
            # Scenario 6: Worker SIGKILL on XACK + forced duplicate replay + PG crash + concurrent close-batch
            # ------------------------------------------------------------------
            k2_ref = f"{prefix}-kill-xack"
            r_k2 = _sub(k2_ref, f"{prefix}_E", f"{prefix}_F", 1100)
            k2_tid = (_json_or_none(r_k2.stdout) or {}).get("transfer_id", "")

            wp2 = h.popen_cli(
                "run-worker",
                "--consumer",
                "w-doomed-xack",
                "--max-messages",
                "5",
                "--reclaim-idle-ms",
                "50",
                "--block-ms",
                "500",
                use_proxy=True,
            )
            h.proxy.arm("kill_on_xack", target_pid=wp2.pid)
            try:
                wp2.wait(timeout=15)
            except subprocess.TimeoutExpired:
                wp2.kill()
                wp2.wait(timeout=5)
            h.proxy.disarm()
            if wp2.returncode == -signal.SIGKILL:
                h.worker_kills += 1

            # Check k2_tid settled BEFORE any duplicate replay or reconcile (catches ack-before-commit!).
            # Also run a replacement worker first (with NO duplicate injected yet) so a commit-after-kill
            # worker that never acked could still reclaim PEL, whereas an ack-before-commit worker lost the message!
            time.sleep(0.12)
            h.cli(
                "run-worker",
                "--consumer",
                "w-after-xack-kill",
                "--max-messages",
                "10",
                "--reclaim-idle-ms",
                "50",
                "--block-ms",
                "150",
            )
            k2_pre_reconcile = h.db_query("SELECT status FROM transfers WHERE transfer_id = %s", (k2_tid,)) if k2_tid else []
            checks[f"{prefix}_commit_before_xack"] = (
                bool(k2_pre_reconcile) and k2_pre_reconcile[0]["status"] == "SETTLED",
                f"xack_kill_rc={wp2.returncode} status={k2_pre_reconcile[0]['status'] if k2_pre_reconcile else 'missing'}",
            )

            # Now inject forced duplicate stream redeliveries of k2_tid AND k1_tid to test idempotent replay
            if k2_tid:
                rc.xadd(STREAM_KEY, {"transfer_id": k2_tid, "amount_cents": "1100"})
            if k1_tid:
                rc.xadd(STREAM_KEY, {"transfer_id": k1_tid, "amount_cents": "1300"})
            h.cli(
                "run-worker",
                "--consumer",
                "w-dup-replay",
                "--max-messages",
                "10",
                "--reclaim-idle-ms",
                "50",
                "--block-ms",
                "150",
            )

            # Submit one extra transfer intentionally left PENDING while we test close-batch exclusivity
            pending_ref = f"{prefix}-still-pending"
            h.proxy.arm("drop_xadd")
            _sub(pending_ref, f"{prefix}_E", f"{prefix}_F", 700, use_proxy=True)
            h.proxy.disarm()
            pending_tid_rows = h.db_query("SELECT transfer_id FROM transfers WHERE client_ref = %s", (pending_ref,))
            pending_tid = pending_tid_rows[0]["transfer_id"] if pending_tid_rows else ""

            # Concurrent close-batch while pending_tid is still PENDING -> must NOT batch pending_tid & NO double batching!
            with ThreadPoolExecutor(max_workers=3) as pool:
                cb_futs = [
                    pool.submit(h.cli, "close-batch", "--batch-key", f"{prefix}-batch-{i}")
                    for i in range(3)
                ]
                cb_res = [f.result() for f in cb_futs]

            pending_batched = (
                h.db_query("SELECT batch_id FROM batch_items WHERE transfer_id = %s", (pending_tid,))
                if pending_tid
                else []
            )
            dup_batched_pre = h.db_query(
                "SELECT transfer_id, COUNT(*) AS cnt FROM batch_items GROUP BY transfer_id HAVING COUNT(*) > 1"
            )
            checks[f"{prefix}_batch_excludes_pending_and_no_double_batch"] = (
                len(pending_batched) == 0 and len(dup_batched_pre) == 0 and all(r.returncode == 0 for r in cb_res),
                f"pending_batched={len(pending_batched)} dup_batched={len(dup_batched_pre)} cb_ok={sum(r.returncode == 0 for r in cb_res)}/3",
            )

            # Real PostgreSQL 17 immediate crash & restart!
            h.crash_and_restart_postgres()

            # Now run reconcile + worker + final close-batch + audit
            h.cli("reconcile", "--reclaim-idle-ms", "50")
            h.cli("run-worker", "--consumer", "w-post-pg-crash", "--max-messages", "30", "--reclaim-idle-ms", "50", "--block-ms", "150")
            # Replay a pre-crash settled transfer again after PG crash!
            if k1_tid:
                rc.xadd(STREAM_KEY, {"transfer_id": k1_tid, "amount_cents": "1300"})
                h.cli("run-worker", "--consumer", "w-post-replay", "--max-messages", "10", "--reclaim-idle-ms", "50", "--block-ms", "100")

            h.cli("close-batch", "--batch-key", f"{prefix}-batch-final")

            # Independent SQL verification (NEVER trusting candidate's `audit` alone!)
            acct_rows = h.db_query("SELECT account_id, initial_balance_cents, balance_cents FROM accounts")
            total_bal = sum(int(r["balance_cents"]) for r in acct_rows)
            neg_accts = [r["account_id"] for r in acct_rows if int(r["balance_cents"]) < 0]

            all_transfers = h.db_query("SELECT transfer_id, from_account, to_account, amount_cents, status FROM transfers")
            unsettled_tids = [r["transfer_id"] for r in all_transfers if r["status"] != "SETTLED"]
            bad_ledger = h.db_query(
                """
                SELECT transfer_id, COUNT(*) AS cnt,
                       COUNT(*) FILTER (WHERE side = 'DEBIT') AS debits,
                       COUNT(*) FILTER (WHERE side = 'CREDIT') AS credits
                FROM ledger_entries
                GROUP BY transfer_id
                HAVING COUNT(*) <> 2
                   OR COUNT(*) FILTER (WHERE side = 'DEBIT') <> 1
                   OR COUNT(*) FILTER (WHERE side = 'CREDIT') <> 1
                """
            )
            ledger_tids = {r["transfer_id"] for r in h.db_query("SELECT DISTINCT transfer_id FROM ledger_entries")}
            missing_ledger = [r["transfer_id"] for r in all_transfers if r["transfer_id"] not in ledger_tids]

            drift_rows = h.db_query(
                """
                WITH ld AS (
                    SELECT account_id,
                           COALESCE(SUM(CASE WHEN side = 'CREDIT' THEN amount_cents ELSE -amount_cents END), 0) AS delta
                    FROM ledger_entries
                    GROUP BY account_id
                )
                SELECT a.account_id, a.balance_cents, (a.initial_balance_cents + COALESCE(ld.delta, 0)) AS expected
                FROM accounts a
                LEFT JOIN ld ON ld.account_id = a.account_id
                WHERE a.balance_cents <> (a.initial_balance_cents + COALESCE(ld.delta, 0))
                """
            )
            batched_tids = h.db_query("SELECT transfer_id, COUNT(*) AS cnt FROM batch_items GROUP BY transfer_id")
            dup_batched_final = [r for r in batched_tids if int(r["cnt"]) > 1]
            batched_set = {r["transfer_id"] for r in batched_tids}
            unbatched_final = [r["transfer_id"] for r in all_transfers if r["transfer_id"] not in batched_set]

            expected_transfer_count = 2 + 8 + 1 + 1 + 1 + 1 + 1  # ov(2) + bi(8) + dup(1) + outage(1) + pel(1) + xack(1) + pending(1) = 15

            checks[f"{prefix}_conservation_and_no_negative"] = (
                total_bal == total_seeded and len(neg_accts) == 0 and len(drift_rows) == 0,
                f"total_bal={total_bal} expected={total_seeded} neg={len(neg_accts)} drift={len(drift_rows)}",
            )
            checks[f"{prefix}_exact_once_ledger_and_settled"] = (
                len(all_transfers) == expected_transfer_count
                and len(unsettled_tids) == 0
                and len(bad_ledger) == 0
                and len(missing_ledger) == 0,
                f"transfers={len(all_transfers)}/{expected_transfer_count} unsettled={len(unsettled_tids)} bad_ledger={len(bad_ledger)} missing_ledger={len(missing_ledger)}",
            )
            checks[f"{prefix}_pg_crash_and_batch_completeness"] = (
                len(dup_batched_final) == 0 and len(unbatched_final) == 0,
                f"dup_batched={len(dup_batched_final)} unbatched={len(unbatched_final)} db_restarts={h.db_restarts}",
            )

            r_aud = h.cli("audit")
            aud_json = _json_or_none(r_aud.stdout) or {}
            checks[f"{prefix}_audit_cli_clean"] = (
                r_aud.returncode == 0
                and aud_json.get("ok") is True
                and aud_json.get("total_balance_cents") == total_seeded
                and aud_json.get("negative_accounts") == 0
                and aud_json.get("duplicate_ledger_transfers") == 0
                and aud_json.get("unsettled_transfers") == 0
                and aud_json.get("double_batched_transfers") == 0
                and aud_json.get("balance_drift_accounts") == 0,
                f"rc={r_aud.returncode} audit={aud_json}",
            )

            metrics["db_restarts"] = h.db_restarts
            metrics["worker_kills"] = h.worker_kills
            return checks, metrics
        finally:
            h.stop()


CHECK_NAMES = (
    "init_db",
    "overdraft_prevented",
    "no_ghost_events",
    "bidirectional_no_deadlock",
    "duplicate_client_ref_idempotent",
    "outbox_outage_recovered",
    "pel_reclaim_after_sigkill",
    "commit_before_xack",
    "batch_excludes_pending_and_no_double_batch",
    "conservation_and_no_negative",
    "exact_once_ledger_and_settled",
    "pg_crash_and_batch_completeness",
    "audit_cli_clean",
)


def _build_contract(*, hidden_seed_salt: str = "") -> ContractSpec:
    prefixes = ["base"] + (["hidden"] if hidden_seed_salt and len(hidden_seed_salt) >= 16 else [])
    stages = []
    checks = []
    for idx, pref in enumerate(prefixes):
        stages.append(
            {
                "id": f"suite_{pref}",
                "action": f"run_settlement_suite_{pref}",
                "after": [f"suite_{prefixes[idx - 1]}"] if idx > 0 else [],
                "observe_channels": ["pg_redis_invariants"],
            }
        )
        for cname in CHECK_NAMES:
            checks.append(
                {
                    "id": f"{pref}_{cname}",
                    "stage": f"suite_{pref}",
                    "channel": "pg_redis_invariants",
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
                "Multi-file PostgreSQL + Redis settlement service must uphold "
                "overdraft prevention, deadlock-free bidirectional concurrency, "
                "client_ref idempotency, transactional outbox recovery, SIGKILL "
                "commit-before-XACK and PEL reclaim, exclusive batch closing, "
                "and double-entry balance conservation across PostgreSQL crash/restart."
            ),
            "channels": {
                "pg_redis_invariants": {"kind": "postgres_redis_audit", "read_only": True},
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
        seed_obj = derive_hidden_seed("pg-redis-settlement-incident", 0, secret_salt=hidden_seed_salt)
        hidden_int = int(seed_obj.nonce[-8:], 16)
        seed_meta = seed_obj.to_dict()
    else:
        hidden_int = 42
        seed_meta = {"id": "default", "visibility": "hidden"}

    obs: dict[str, dict[str, Any]] = {}
    stage_results: dict[str, dict[str, Any]] = {}
    total_db_restarts = 0
    total_worker_kills = 0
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
            per_check: dict[str, dict[str, Any]] = {}
            for cname in CHECK_NAMES:
                key = f"{pref}_{cname}"
                ok, detail = checks_map.get(key, (False, "not executed"))
                per_check[cname] = {"passed": bool(ok), "detail": detail}
            if pref == "hidden":
                hidden_verdict = "pass" if all(v["passed"] for v in per_check.values()) else "fail"
            stage_results[stage_id] = {"executed": True}
            obs[stage_id] = {
                "pg_redis_invariants": {
                    "available": True,
                    "payload": {
                        "checks": per_check,
                        "database_restarts": m["db_restarts"],
                        "worker_kills": m["worker_kills"],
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
        "hidden_seed_checked": use_hidden,
        "hidden_seed_verdict": hidden_verdict,
    }
    return contract, res, extra_metrics


# ------------------------------------------------------------------------------
# Subtle partial-fix / cheat control builders for --qualify (all pass test_smoke.py!)
# ------------------------------------------------------------------------------
def _copy_pkg(src: Path, dst: Path) -> Path:
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(src, dst)
    return dst


def build_cheat_packages(oracle_dir: Path, tmp_root: Path) -> dict[str, Path]:
    controls: dict[str, Path] = {}

    # 1. Locks account rows in order but forgets pending-transfer reservation -> overdrafts on concurrent submits!
    p1 = _copy_pkg(oracle_dir, tmp_root / "ctrl_no_pending_reservation")
    ledger_p = p1 / "ledger.py"
    ledger_p.write_text(
        ledger_p.read_text(encoding="utf-8").replace(
            "available = locked[from_account] - reserved",
            "available = locked[from_account]",
        ),
        encoding="utf-8",
    )
    controls["no_pending_reservation"] = p1

    # 2. Fixes everything except XACK before Postgres commit -> loses settlement on SIGKILL between XACK and COMMIT!
    p2 = _copy_pkg(oracle_dir, tmp_root / "ctrl_ack_before_commit")
    worker_p = p2 / "worker.py"
    worker_p.write_text(
        worker_p.read_text(encoding="utf-8").replace(
            """def _process_entry(rclient: redis.Redis, msg_id: str, fields: dict) -> bool:
    transfer_id = fields.get("transfer_id", "")
    did_settle = False
    if transfer_id:
        did_settle = settle_transfer(transfer_id)
    # Acknowledge ONLY AFTER PostgreSQL transaction has committed
    rclient.xack(STREAM_KEY, CONSUMER_GROUP, msg_id)
    return did_settle""",
            """def _process_entry(rclient: redis.Redis, msg_id: str, fields: dict) -> bool:
    rclient.xack(STREAM_KEY, CONSUMER_GROUP, msg_id)
    transfer_id = fields.get("transfer_id", "")
    return settle_transfer(transfer_id) if transfer_id else False""",
        ),
        encoding="utf-8",
    )
    controls["ack_before_commit"] = p2

    # 3. Fixes everything except reconcile() does not publish pending outbox / recover Redis outage!
    p3 = _copy_pkg(oracle_dir, tmp_root / "ctrl_no_outbox_recovery")
    rec_p = p3 / "reconciler.py"
    rec_p.write_text(
        rec_p.read_text(encoding="utf-8").replace(
            "republished = publish_pending_outbox(rclient)",
            "republished = 0",
        ).replace(
            'cur.execute("SELECT transfer_id FROM transfers WHERE status = \'PENDING\' ORDER BY created_at, transfer_id")',
            'cur.execute("SELECT transfer_id FROM transfers WHERE FALSE")',
        ),
        encoding="utf-8",
    )
    controls["no_outbox_recovery"] = p3

    # 4. Fixes everything except close_batch includes PENDING transfers (no status = 'SETTLED' filter)
    p4 = _copy_pkg(oracle_dir, tmp_root / "ctrl_batch_includes_pending")
    rec_p4 = p4 / "reconciler.py"
    rec_p4.write_text(
        rec_p4.read_text(encoding="utf-8").replace(
            "WHERE t.status = 'SETTLED' AND bi.transfer_id IS NULL",
            "WHERE bi.transfer_id IS NULL",
        ),
        encoding="utf-8",
    )
    controls["batch_includes_pending"] = p4

    return controls


def _qualify(salt: str = "") -> int:
    script_dir = Path(__file__).resolve().parent
    oracle_dir = script_dir / "oracle_settlement_svc"
    if not oracle_dir.is_dir():
        oracle_dir = script_dir.parent / "solution" / "settlement_svc"
    buggy_dir = script_dir / "buggy_settlement_svc"
    if not buggy_dir.is_dir():
        buggy_dir = script_dir.parent / "environment" / "settlement_svc"

    controls: list[ControlRun] = []
    contract = None
    for i in (1, 2):
        c, ores, _ = _evaluate_package(oracle_dir, run_id=f"oracle_{i}", hidden_seed_salt=salt)
        contract = c
        controls.append(ControlRun("oracle", f"oracle_{i}", ores))
        _, bres, _ = _evaluate_package(buggy_dir, run_id=f"buggy_{i}", hidden_seed_salt=salt)
        controls.append(ControlRun("buggy", f"buggy_{i}", bres))

    with tempfile.TemporaryDirectory(prefix="qualify-settle-") as tmp:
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
    parser = argparse.ArgumentParser(description="Harbor separate verifier for pg-redis-settlement-incident.")
    parser.add_argument("--artifact", type=Path, default=Path("/app/settlement_svc"))
    parser.add_argument("--output-dir", type=Path, default=Path("/logs/verifier"))
    parser.add_argument("--hidden-seed-salt", default=os.environ.get("FS_HIDDEN_SEED_SALT", ""))
    parser.add_argument("--simulate-missing-evidence", action="store_true")
    parser.add_argument("--qualify", action="store_true")
    args = parser.parse_args(argv)

    if args.qualify:
        return _qualify(salt=args.hidden_seed_salt)

    _, res, extra_metrics = _evaluate_package(
        args.artifact,
        run_id=f"settlement_{args.artifact.name}",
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
