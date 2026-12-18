#!/usr/bin/env python3
"""Run visible happy-path smoke checks against ephemeral local PostgreSQL, Redis, and sink."""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from typing import Any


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


def _start_local_sink(port: int) -> ThreadingHTTPServer:
    lock = threading.Lock()
    entities: dict[str, dict[str, Any]] = {}
    entity_epochs: dict[str, int] = {}
    deliveries: list[dict[str, Any]] = []
    idem_responses: dict[str, dict[str, Any]] = {}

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
            with lock:
                if self.path == "/v1/entities":
                    self._send(200, {"entities": list(entities.values())})
                    return
                if self.path == "/v1/deliveries":
                    self._send(200, {"deliveries": list(deliveries)})
                    return
            self._send(404, {"error": "not_found"})

        def do_POST(self) -> None:
            if self.path != "/v1/events":
                self._send(404, {"error": "not_found"})
                return
            length = int(self.headers.get("Content-Length", "0"))
            body = json.loads(self.rfile.read(length).decode("utf-8"))
            entity_id = str(body["entity_id"])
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

            with lock:
                cur_epoch = entity_epochs.get(entity_id, 0)
                if writer_epoch is not None and writer_epoch < cur_epoch:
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

                if idem_key and idem_key in idem_responses:
                    if writer_epoch is not None and writer_epoch > cur_epoch:
                        entity_epochs[entity_id] = writer_epoch
                        if entity_id in entities:
                            entities[entity_id]["last_writer_epoch"] = writer_epoch
                    cached = dict(idem_responses[idem_key])
                    cached["replayed"] = True
                    self._send(200, cached)
                    return

                if writer_epoch is not None and writer_epoch > cur_epoch:
                    entity_epochs[entity_id] = writer_epoch

                dlv_id = f"dlv_{len(deliveries) + 1}"
                rec = {
                    "delivery_id": dlv_id,
                    "event_id": str(body["event_id"]),
                    "entity_id": entity_id,
                    "status": str(body["status"]),
                    "version": int(body["version"]),
                    "amount_cents": int(body["amount_cents"]),
                    "idempotency_key": idem_key,
                    "writer_epoch": writer_epoch,
                }
                deliveries.append(rec)
                entities[entity_id] = {
                    "entity_id": entity_id,
                    "status": rec["status"],
                    "version": rec["version"],
                    "amount_cents": rec["amount_cents"],
                    "last_writer_epoch": entity_epochs.get(entity_id),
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
                    idem_responses[idem_key] = dict(resp)
                self._send(200, resp)

    srv = ThreadingHTTPServer(("127.0.0.1", port), SinkHandler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv


def main() -> int:
    pkg_dir = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path("/app/outbox_dispatcher")
    if not (pkg_dir / "__init__.py").exists():
        print(f"missing package directory: {pkg_dir}", file=sys.stderr)
        return 2

    smoke_test = Path(__file__).resolve().parent / "tests" / "test_smoke.py"
    pg_port = _free_port()
    redis_port = _free_port()
    sink_port = _free_port()

    with tempfile.TemporaryDirectory(prefix="smoke-outbox-disp-") as tmp:
        root = Path(tmp)
        pgdata = root / "pgdata"
        pgsock = root / "pgsock"
        pgsock.mkdir(parents=True, exist_ok=True)
        redis_dir = root / "redis"
        redis_dir.mkdir(parents=True, exist_ok=True)

        stage = root / "stage"
        stage.mkdir(parents=True, exist_ok=True)
        shutil.copytree(pkg_dir, stage / "outbox_dispatcher")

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
        sink_srv = _start_local_sink(sink_port)
        try:
            _wait_tcp(pg_port)
            _wait_tcp(redis_port)
            _wait_tcp(sink_port)
            subprocess.run(
                ["createdb", "-h", "127.0.0.1", "-p", str(pg_port), "-U", "postgres", "dispatcher"],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )

            env = dict(os.environ)
            env["DATABASE_URL"] = f"postgresql://postgres@127.0.0.1:{pg_port}/dispatcher"
            env["REDIS_URL"] = f"redis://127.0.0.1:{redis_port}/0"
            env["SINK_URL"] = f"http://127.0.0.1:{sink_port}"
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
            sink_srv.shutdown()
            sink_srv.server_close()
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
