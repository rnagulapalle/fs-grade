"""Happy-path smoke test for a local 3-node raftkv cluster."""
from __future__ import annotations

import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import time

from raftkv import ClusterClient


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _wait_leader(client: ClusterClient, timeout: float = 8.0) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        statuses = client.status_all()
        leaders = [s for s in statuses if s.get("role") == "leader"]
        if len(leaders) == 1:
            return str(leaders[0]["node_id"])
        time.sleep(0.1)
    raise AssertionError(f"no single leader elected: {client.status_all()}")


def test_smoke_three_node_cluster_crud_and_audit(tmp_path: Path) -> None:
    data_root = Path(os.environ.get("SMOKE_DATA_DIR", str(tmp_path / "cluster")))
    node_ids = ["node-1", "node-2", "node-3"]
    ports = {nid: _free_port() for nid in node_ids}
    endpoints = {nid: f"http://127.0.0.1:{ports[nid]}" for nid in node_ids}
    peers_arg = ",".join(f"{nid}={url}" for nid, url in endpoints.items())

    procs: list[subprocess.Popen[str]] = []
    try:
        for nid in node_ids:
            ndir = data_root / nid
            ndir.mkdir(parents=True, exist_ok=True)
            p = subprocess.Popen(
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
                    str(ports[nid]),
                    "--peers",
                    peers_arg,
                    "--data-dir",
                    str(ndir),
                    "--election-timeout-ms",
                    "180",
                    "--heartbeat-ms",
                    "45",
                    "--snapshot-threshold",
                    "50",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env=dict(os.environ),
            )
            procs.append(p)

        client = ClusterClient(endpoints, timeout_sec=6.0)
        leader = _wait_leader(client)
        assert leader in node_ids

        r_put = client.put("smoke:alpha", "hello", request_id="smoke-req-1")
        assert r_put["ok"] is True and r_put["value"] == "hello"

        r_get = client.get("smoke:alpha")
        assert r_get["found"] is True and r_get["value"] == "hello"

        r_inc1 = client.incr("smoke:counter", delta=3, request_id="smoke-req-2")
        assert r_inc1["value"] == 3
        r_inc2 = client.incr("smoke:counter", delta=4, request_id="smoke-req-3")
        assert r_inc2["value"] == 7

        r_cas_ok = client.cas("smoke:alpha", "hello", "world", request_id="smoke-req-4")
        assert r_cas_ok["swapped"] is True and r_cas_ok["value"] == "world"

        r_cas_miss = client.cas("smoke:alpha", "stale", "nope", request_id="smoke-req-5")
        assert r_cas_miss["swapped"] is False and r_cas_miss["value"] == "world"

        r_del = client.delete("smoke:alpha", request_id="smoke-req-6")
        assert r_del["deleted"] is True
        assert client.get("smoke:alpha")["found"] is False

        # Wait briefly for all 3 nodes to replicate and converge
        deadline = time.monotonic() + 5.0
        converged = False
        while time.monotonic() < deadline:
            statuses = client.status_all()
            if (
                len(statuses) == 3
                and all(s.get("commit_index", 0) >= 5 for s in statuses)
                and len({s.get("state_digest") for s in statuses}) == 1
            ):
                converged = True
                break
            time.sleep(0.08)
        assert converged, f"cluster did not replicate cleanly: {client.status_all()}"

        # CLI audit smoke
        ep_csv = ",".join(endpoints.values())
        proc_audit = subprocess.run(
            [sys.executable, "-m", "raftkv.cli", "audit", "--endpoints", ep_csv],
            capture_output=True,
            text=True,
            env=dict(os.environ),
            timeout=10,
        )
        assert proc_audit.returncode == 0, proc_audit.stdout + proc_audit.stderr
        rep = json.loads(proc_audit.stdout)
        assert rep["ok"] is True
    finally:
        for p in procs:
            if p.poll() is None:
                p.terminate()
        for p in procs:
            try:
                p.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(timeout=2.0)
